package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/atrabilis/modbus-agent/internal"
	"github.com/atrabilis/modbus-agent/storage"
	"github.com/atrabilis/modbus-agent/storage/postgres"
	"github.com/atrabilis/modbus-agent/storage/postgres_readings"
	"github.com/atrabilis/modbus-agent/storage/postgres_shadow"

	dotenv "github.com/joho/godotenv"
)

var (
	configPath      = flag.String("config", "", "Path to the config file")
	envPath         = flag.String("env-file", "/etc/atamostec/modbus-agent/modbus-agent.env", "Path to the dotenv file")
	interrogateOnly = flag.Bool("read-only", false, "Read and print the values without storing them; needs no storage section and no dotenv file")
	checkConfig     = flag.Bool("check-config", false, "Validate the register configuration and exit (status 1 if a register cannot be decoded)")
	showVersion     = flag.Bool("version", false, "Print the version and exit")
)

type storageWriter interface {
	Name() string
	Available() bool
	Write(tags map[string]string, fields map[string]interface{}, ts time.Time)
	Flush()
	Close()
}

type sample struct {
	Tags      map[string]string
	Fields    map[string]interface{}
	Timestamp time.Time

	// Used only by the readings output; the other outputs ignore them.
	Field    string             // register name
	Rounded  interface{}        // value rounded to the register resolution
	Block    *internal.RawBlock // the read this value was decoded from
	SlaveID  int
	MapHash  string
	Protocol string
}

type countingPollSession struct {
	internal.PollSession
	requests       int
	failedRequests int
}

func (s *countingPollSession) ReadCoils(address, quantity uint16) (results []byte, err error) {
	s.requests++
	results, err = s.PollSession.ReadCoils(address, quantity)
	if err != nil {
		s.failedRequests++
	}
	return results, err
}

func (s *countingPollSession) ReadHoldingRegisters(address, quantity uint16) (results []byte, err error) {
	s.requests++
	results, err = s.PollSession.ReadHoldingRegisters(address, quantity)
	if err != nil {
		s.failedRequests++
	}
	return results, err
}

func (s *countingPollSession) ReadInputRegisters(address, quantity uint16) (results []byte, err error) {
	s.requests++
	results, err = s.PollSession.ReadInputRegisters(address, quantity)
	if err != nil {
		s.failedRequests++
	}
	return results, err
}

func (s *countingPollSession) RequestCount() int {
	return s.requests
}

func (s *countingPollSession) FailedRequestCount() int {
	return s.failedRequests
}

const postgresWriteWorkers = 8

func aggregateSamplesForPostgres(samples []sample) []sample {
	rowsByKey := make(map[string]*sample, len(samples))
	order := make([]string, 0, len(samples))

	for i, s := range samples {
		deviceName := firstNonEmptyTagValue(s.Tags, "device_name", "device")
		slaveName := firstNonEmptyTagValue(s.Tags, "slave_name", "slave")

		// Keep malformed samples isolated so writer warnings remain visible.
		key := fmt.Sprintf("invalid:%d", i)
		if deviceName != "" && slaveName != "" {
			seriesKey, _ := internal.BuildSeriesMetadata(s.Tags)
			key = fmt.Sprintf("%s|%s|%s|%s", s.Timestamp.UTC().Format(time.RFC3339Nano), deviceName, slaveName, seriesKey)
		}

		existing, ok := rowsByKey[key]
		if !ok {
			rowsByKey[key] = &sample{
				Tags:      copyStringMap(s.Tags),
				Fields:    copyInterfaceMap(s.Fields),
				Timestamp: s.Timestamp,
			}
			order = append(order, key)
			continue
		}

		for k, v := range s.Tags {
			if strings.TrimSpace(v) == "" {
				continue
			}
			if strings.TrimSpace(existing.Tags[k]) == "" {
				existing.Tags[k] = v
			}
		}
		for k, v := range s.Fields {
			existing.Fields[k] = v
		}
	}

	rows := make([]sample, 0, len(order))
	for _, key := range order {
		rows = append(rows, *rowsByKey[key])
	}
	return rows
}

func firstNonEmptyTagValue(tags map[string]string, keys ...string) string {
	for _, k := range keys {
		if tags == nil {
			return ""
		}
		if v := strings.TrimSpace(tags[k]); v != "" {
			return v
		}
	}
	return ""
}

func copyStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func copyInterfaceMap(in map[string]interface{}) map[string]interface{} {
	if len(in) == 0 {
		return map[string]interface{}{}
	}
	out := make(map[string]interface{}, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func writeSamplesWithWorkers(w storageWriter, rows []sample, workers int) {
	if len(rows) == 0 {
		return
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(rows) {
		workers = len(rows)
	}
	if workers == 1 {
		for _, s := range rows {
			w.Write(s.Tags, s.Fields, s.Timestamp)
		}
		return
	}

	jobs := make(chan sample, workers*2)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := range jobs {
				w.Write(s.Tags, s.Fields, s.Timestamp)
			}
		}()
	}
	for _, s := range rows {
		jobs <- s
	}
	close(jobs)
	wg.Wait()
}

func isPostgresWriter(w storageWriter) bool {
	switch w.(type) {
	case *postgres.Writer, *postgres_shadow.Writer:
		return true
	default:
		return false
	}
}

func decodeRegisterValue(ts time.Time, reg internal.Register, decodedResp []byte, out *strings.Builder) (interface{}, bool) {
	switch reg.Datatype {
	case "U8":
		v := float64(internal.U8(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "U16":
		v := float64(internal.U16(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "S16":
		v := float64(internal.S16(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "U32":
		v := float64(internal.U32(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "S32":
		v := float64(internal.S32(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "STR", "UTF8":
		s := internal.UTF8(decodedResp)
		fmt.Fprintf(out, "    [%s] %-28s -> %s %s\n", ts, reg.Name, s, reg.Unit)
		return s, true

	case "HEX":
		s := internal.RawHex(decodedResp)
		fmt.Fprintf(out, "    [%s] %-28s -> %s %s\n", ts, reg.Name, s, reg.Unit)
		return s, true

	case "U32LE":
		v := float64(internal.U32LE(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "S32LE":
		v := float64(internal.S32LE(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "F32BE":
		v := float64(internal.F32BE(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "U64BE":
		v := float64(internal.U64BE(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	case "S64BE":
		v := float64(internal.S64BE(decodedResp)) * reg.Gain
		fmt.Fprintf(out, "    [%s] %-28s -> %.6f %s\n", ts, reg.Name, v, reg.Unit)
		return v, true

	default:
		fmt.Fprintf(out, "    unknown datatype=%q at addr=%d\n", reg.Datatype, reg.Register)
		return nil, false
	}
}

// maxUnanswered is how many consecutive blocks may stay without reply before
// the next ones are tried only once, so that a device that is off does not make
// the run longer. The retries come back with the first reply.
const maxUnanswered = 3

func pollDevice(plant string, dev internal.Device, ts time.Time) ([]sample, string, int, int, error) {
	var out strings.Builder
	fmt.Fprintf(&out, "Device: %s\n", dev.Name)

	baseSession, err := internal.NewPollSession(dev)
	if err != nil {
		addr := dev.Address()
		fmt.Fprintf(&out, "  ERROR: unable to connect to Modbus endpoint %s (%s): %v\n", addr, dev.TransportMode(), err)
		return nil, out.String(), 0, 0, err
	}
	session := &countingPollSession{PollSession: baseSession}
	defer func() { _ = session.Close() }()

	deviceSamples := make([]sample, 0, 256)
	activeSlaves := make([]internal.Slave, 0, len(dev.Slaves))
	for _, slave := range dev.Slaves {
		fmt.Fprintf(&out, "  Slave: %s\n", slave.Name)
		if !internal.RunSlaveHealthcheck(dev, slave, session) {
			fmt.Fprintf(&out, "    healthcheck failed for slave %s; skipping\n", slave.Name)
			if internal.ShouldFailRunOnDeviceFailure(dev) {
				return nil, out.String(), session.RequestCount(), session.FailedRequestCount(), fmt.Errorf("healthcheck failed for slave %s", slave.Name)
			}
			if !slave.SkipHealthcheck {
				continue
			}
		}
		activeSlaves = append(activeSlaves, slave)
	}

	plannedDevice := dev
	plannedDevice.Slaves = activeSlaves
	protocol := internal.ProtocolName(dev)
	mapHashes := make(map[string]string, len(activeSlaves))
	for _, slave := range activeSlaves {
		mapHashes[slave.Name], _ = internal.SlaveMap(slave)
	}
	unanswered := 0 // consecutive blocks without reply
	for _, block := range internal.PlanReadBlocks(plannedDevice) {
		session.SetSlaveID(byte(block.SlaveID))
		blockReg := internal.Register{
			Register:     block.StartAddress,
			FunctionCode: block.FunctionCode,
			Words:        block.WordCount,
		}

		rawBlock, err := internal.ReadRegisters(session, blockReg, 0)
		retries := 0
		for err != nil && unanswered < maxUnanswered && retries < dev.ReadRetryCount(err) {
			retries++
			rawBlock, err = internal.ReadRegisters(session, blockReg, 0)
		}
		if internal.IsNoReply(err) {
			unanswered++
		} else {
			unanswered = 0
		}
		if retries > 0 && err == nil {
			fmt.Fprintf(&out, "    read answered after %d retries fc=%d addr=%d words=%d\n",
				retries, blockReg.FunctionCode, blockReg.Register, blockReg.Words)
		}
		if err != nil {
			for _, item := range block.PlannedReads {
				fmt.Fprintf(&out, "    read err fc=%d addr=%d words=%d: %v\n", item.Register.FunctionCode, item.Register.Register, item.Register.Words, err)
			}
			continue
		}

		rawRead := &internal.RawBlock{
			FunctionCode: block.FunctionCode,
			StartAddress: block.StartAddress,
			Quantity:     block.WordCount,
			Data:         append([]byte(nil), rawBlock...),
		}

		for _, item := range block.PlannedReads {
			reg := item.Register
			slave := item.Slave
			if reg.Name == "" {
				fmt.Fprintf(&out, "    register at addr=%d has empty name; skipping\n", reg.Register)
				continue
			}

			rawResp, err := internal.SliceRegisterBytesFromBlock(block, item, rawBlock)
			if err != nil {
				fmt.Fprintf(&out, "    decode slice err fc=%d addr=%d words=%d: %v\n", reg.FunctionCode, reg.Register, reg.Words, err)
				continue
			}

			decodedResp, err := internal.DecodeResponseBytes(reg, rawResp)
			if err != nil {
				fmt.Fprintf(&out, "    decode err fc=%d addr=%d words=%d: %v\n", reg.FunctionCode, reg.Register, reg.Words, err)
				continue
			}

			writeValue, ok := decodeRegisterValue(ts, reg, decodedResp, &out)
			if !ok {
				continue
			}

			tags := internal.MergeTags(plant, &dev, &slave, &reg)
			fields := map[string]interface{}{
				reg.Name:          writeValue,
				"raw_" + reg.Name: internal.RawHex(rawResp),
			}
			deviceSamples = append(deviceSamples, sample{
				Tags:      tags,
				Fields:    fields,
				Timestamp: ts,
				Field:     reg.Name,
				Rounded:   internal.RoundValue(reg, writeValue),
				Block:     rawRead,
				SlaveID:   slave.SlaveID,
				MapHash:   mapHashes[slave.Name],
				Protocol:  protocol,
			})
		}
	}

	return deviceSamples, out.String(), session.RequestCount(), session.FailedRequestCount(), nil
}

func main() {
	// Stage 0: bootstrap (flags, environment, and execution timing).
	_ = parseOptions(flag.CommandLine, os.Args[1:], os.Stderr) // exits by itself on error
	if *showVersion {
		printVersion()
		return
	}
	collectorVersion := agentVersion()
	fmt.Println("modbus-agent", collectorVersion)
	fmt.Println("Time of execution:", time.Now().UTC().Format("2006-01-02 15:04:05"))
	if *configPath == "" {
		log.Fatal("--config is required")
	}

	// Validation needs neither the dotenv file nor network access, so it can
	// run on the deploy host before the config is installed.
	if *checkConfig {
		os.Exit(runCheckConfig(*configPath))
	}

	// The environment only holds the connection values of the outputs.
	if !*interrogateOnly {
		if err := dotenv.Load(*envPath); err != nil {
			log.Fatalf("Error loading .env file: %v", err)
		}
	}

	runStart := time.Now()
	begin := runStart

	// Stage 1: load polling configuration (devices/slaves/registers).
	var devices internal.Devices
	if err := internal.LoadRegisters(*configPath, &devices); err != nil {
		log.Fatalf("Error loading registers file: %v", err)
	}
	warnUnknownKeys(*configPath, os.Stdout)
	resolution, err := devices.Resolution()
	if err != nil {
		log.Fatalf("Error in config: %v", err)
	}
	// One timestamp for the whole run, rounded down to the configured step.
	ts := runStart.Truncate(resolution).UTC()
	// Skip registers that cannot be decoded instead of dropping their values on
	// every read; the rest of the device is still collected.
	devices, registerIssues := internal.ValidateDevices(devices)
	for _, item := range devices.Devices {
		for _, problem := range internal.ValidateDevice(item.Device) {
			fmt.Printf("WARNING: device %q: %s\n", item.Device.Name, problem)
		}
	}
	for _, issue := range registerIssues {
		fmt.Printf("WARNING: skipping invalid register %s\n", issue)
	}

	var writers []storageWriter
	var readingsWriters []readingsWriter
	// Outputs that could not start. Each output is independent: the run goes
	// on with the others and exits with an error at the end.
	var initFailures []string

	// Stage 2: initialize storage outputs from storage.outputs[].
	if *interrogateOnly {
		fmt.Println("Interrogation-only mode enabled: skipping writes to all configured storage outputs")
	} else {
		storageCfg, err := storage.LoadConfig(*configPath)
		if err != nil {
			log.Fatalf("Error loading storage config: %v", err)
		}

		enabledOutputs := 0
		for i, output := range storageCfg.Outputs {
			if !output.IsEnabled() {
				continue
			}
			enabledOutputs++

			kind, pgCfg, deprecated, err := output.Resolve()
			if err != nil {
				log.Fatalf("Error in storage.outputs[%d]: %v", i, err)
			}
			if deprecated != "" {
				fmt.Printf("WARNING: %s\n", deprecated)
			}

			var initErr error
			switch kind {
			case storage.KindPostgres:
				w, err := postgres.NewWriter(output.Name, postgres.Config(pgCfg))
				if initErr = err; err == nil {
					writers = append(writers, w)
				}
			case storage.KindPostgresShadow:
				w, err := postgres_shadow.NewWriter(output.Name, postgres_shadow.Config(pgCfg))
				if initErr = err; err == nil {
					writers = append(writers, w)
				}
			case storage.KindPostgresReadings:
				if !internal.ValidSource(devices.Source) {
					initErr = fmt.Errorf("the config needs a top-level source (lowercase letters, digits and _), got %q", devices.Source)
					break
				}
				cfg := postgres_readings.Config{
					HostEnv:     pgCfg.HostEnv,
					PortEnv:     pgCfg.PortEnv,
					UserEnv:     pgCfg.UserEnv,
					PasswordEnv: pgCfg.PasswordEnv,
					DatabaseEnv: pgCfg.DatabaseEnv,
					Schema:      pgCfg.Schema,
					Table:       pgCfg.Table,
					MapsTable:   output.PostgresReadings.MapsTable,
				}
				w, err := postgres_readings.NewWriter(output.Name, cfg)
				if initErr = err; err == nil {
					readingsWriters = append(readingsWriters, w)
				}
			}
			if initErr != nil {
				fmt.Printf("ERROR: storage output %q not started: %v\n", output.Name, initErr)
				initFailures = append(initFailures, fmt.Sprintf("%s (%v)", output.Name, initErr))
			}
		}

		if enabledOutputs == 0 {
			log.Fatalf("No enabled storage outputs configured")
		}
		if len(writers)+len(readingsWriters) == 0 {
			log.Fatalf("No storage output could be started: %s", strings.Join(initFailures, "; "))
		}
		defer func() {
			for _, w := range writers {
				w.Close()
			}
			for _, w := range readingsWriters {
				w.Close()
			}
		}()
	}

	// Stage 3: connect, run optional healthchecks, read/decode Modbus data, and accumulate samples.
	samples := make([]sample, 0, 1024)

	type devicePollResult struct {
		index            int
		deviceName       string
		failRunOnFailure bool
		samples          []sample
		requestCount     int
		failedRequests   int
		output           string
		err              error
	}

	fmt.Printf("Processing %d devices concurrently...\n", len(devices.Devices))
	results := make(chan devicePollResult, len(devices.Devices))
	var wg sync.WaitGroup
	// Devices behind the same address take turns: some servers stop answering
	// when a client opens several connections.
	turns := make(map[string]*sync.Mutex, len(devices.Devices))
	for _, item := range devices.Devices {
		turns[item.Device.Address()] = &sync.Mutex{}
	}
	for idx, devItem := range devices.Devices {
		dev := devItem.Device
		wg.Add(1)
		go func(idx int, plant string, dev internal.Device) {
			defer wg.Done()
			turn := turns[dev.Address()]
			turn.Lock()
			defer turn.Unlock()

			deviceSamples, output, requestCount, failedRequests, err := pollDevice(plant, dev, ts)
			results <- devicePollResult{
				index:            idx,
				deviceName:       dev.Name,
				failRunOnFailure: internal.ShouldFailRunOnDeviceFailure(dev),
				samples:          deviceSamples,
				requestCount:     requestCount,
				failedRequests:   failedRequests,
				output:           output,
				err:              err,
			}
		}(idx, devices.Plant, dev)
	}
	wg.Wait()
	close(results)

	failRunErrors := make([]string, 0, 4)
	totalRequests := 0
	totalFailedRequests := 0
	orderedResults := make([]devicePollResult, len(devices.Devices))
	for res := range results {
		orderedResults[res.index] = res
	}
	for _, res := range orderedResults {
		totalRequests += res.requestCount
		totalFailedRequests += res.failedRequests
		if strings.TrimSpace(res.output) != "" {
			fmt.Print(res.output)
		}
		samples = append(samples, res.samples...)
		if res.err != nil && res.failRunOnFailure {
			failRunErrors = append(failRunErrors, fmt.Sprintf("%s (%v)", res.deviceName, res.err))
		}
	}
	if len(failRunErrors) > 0 {
		log.Fatalf("Device failures with healthcheck.on_fail=fail_run: %s", strings.Join(failRunErrors, "; "))
	}

	// Stage 4: dispatch accumulated samples to each configured output.
	if len(writers) > 0 {
		dispatchBegin := time.Now()
		fmt.Printf("Dispatching %d samples to %d storage outputs\n", len(samples), len(writers))
		var postgresRows []sample
		postgresRowsReady := false

		for _, w := range writers {
			outputBegin := time.Now()
			if !w.Available() {
				fmt.Printf("Skipping output: %s (backend unavailable)\n", w.Name())
				continue
			}
			fmt.Printf("Writing to output: %s\n", w.Name())

			if isPostgresWriter(w) {
				if !postgresRowsReady {
					aggBegin := time.Now()
					postgresRows = aggregateSamplesForPostgres(samples)
					postgresRowsReady = true
					fmt.Printf("Row aggregation: %d samples -> %d row upserts (%s)\n", len(samples), len(postgresRows), time.Since(aggBegin))
				}
				workers := runtime.GOMAXPROCS(0)
				if workers > postgresWriteWorkers {
					workers = postgresWriteWorkers
				}
				if workers > len(postgresRows) {
					workers = len(postgresRows)
				}
				if workers < 1 {
					workers = 1
				}
				fmt.Printf("Postgres write workers: %d\n", workers)
				writeBegin := time.Now()
				writeSamplesWithWorkers(w, postgresRows, workers)
				writeDuration := time.Since(writeBegin)
				flushBegin := time.Now()
				w.Flush()
				flushDuration := time.Since(flushBegin)
				fmt.Printf("Output %s timings: write=%s flush=%s total=%s\n", w.Name(), writeDuration, flushDuration, time.Since(outputBegin))
				continue
			}

			writeBegin := time.Now()
			for _, s := range samples {
				w.Write(s.Tags, s.Fields, s.Timestamp)
			}
			writeDuration := time.Since(writeBegin)
			flushBegin := time.Now()
			w.Flush()
			flushDuration := time.Since(flushBegin)
			fmt.Printf("Output %s timings: write=%s flush=%s total=%s\n", w.Name(), writeDuration, flushDuration, time.Since(outputBegin))
		}
		fmt.Printf("Stage 4 dispatch time: %s\n", time.Since(dispatchBegin))
	}

	// Stage 4b: readings outputs take the whole run as readings.
	if len(readingsWriters) > 0 {
		buildBegin := time.Now()
		readings := buildReadings(samples, devices.Source, collectorVersion)
		maps := registerMaps(devices)
		fmt.Printf("Readings: %d samples -> %d readings (%s)\n", len(samples), len(readings), time.Since(buildBegin))
		for _, w := range readingsWriters {
			if !w.Available() {
				fmt.Printf("Skipping output: %s (backend unavailable)\n", w.Name())
				continue
			}
			writeBegin := time.Now()
			w.WriteMaps(maps)
			written, failed := w.WriteReadings(readings)
			fmt.Printf("Output %s: %d readings written, %d failed (%s)\n", w.Name(), written, failed, time.Since(writeBegin))
		}
	}

	// Stage 5: finish execution.
	fmt.Printf("Total Modbus requests: %d\n", totalRequests)
	fmt.Printf("Failed/timeout Modbus requests: %d\n", totalFailedRequests)
	fmt.Println("Time taken:", time.Since(begin))
	if len(initFailures) > 0 {
		log.Fatalf("Storage outputs not started: %s", strings.Join(initFailures, "; "))
	}
}
