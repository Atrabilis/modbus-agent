package internal

import (
	"fmt"
	"log"
	"time"
)

type modbusReadClient interface {
	ReadCoils(address, quantity uint16) (results []byte, err error)
	ReadDiscreteInputs(address, quantity uint16) (results []byte, err error)
	ReadHoldingRegisters(address, quantity uint16) (results []byte, err error)
	ReadInputRegisters(address, quantity uint16) (results []byte, err error)
}

func ShouldFailRunOnDeviceFailure(dev Device) bool {
	return dev.Healthcheck != nil && dev.Healthcheck.IsEnabled() && dev.Healthcheck.OnFailMode() == "fail_run"
}

func RunSlaveHealthcheck(dev Device, slave Slave, session PollSession) bool {
	if slave.SkipHealthcheck {
		return true
	}

	if dev.Healthcheck == nil || !dev.Healthcheck.IsEnabled() {
		return true
	}

	if len(dev.Healthcheck.Probes) == 0 {
		log.Printf("Device %s: healthcheck is enabled but probes are empty", dev.Name)
		return false
	}

	policy := dev.Healthcheck.SuccessPolicyMode()
	passed := 0
	for i, probe := range dev.Healthcheck.Probes {
		if runHealthProbe(dev, i, probe, &slave, session, session) {
			passed++
			if policy == "any" {
				log.Printf("Device %s: healthcheck passed (policy=any)", dev.Name)
				return true
			}
		} else if policy == "all" {
			log.Printf("Device %s: healthcheck failed (policy=all)", dev.Name)
			return false
		}
	}

	if policy == "all" {
		log.Printf("Device %s: healthcheck passed (policy=all)", dev.Name)
		return true
	}

	if passed > 0 {
		log.Printf("Device %s: healthcheck passed (policy=any)", dev.Name)
		return true
	}
	log.Printf("Device %s: healthcheck failed (policy=any)", dev.Name)
	return false
}

func runHealthProbe(dev Device, idx int, probe HealthcheckProbe, slave *Slave, session PollSession, client modbusReadClient) bool {
	devName := dev.Name
	probeName := probe.Name
	if probeName == "" {
		probeName = fmt.Sprintf("probe_%d", idx)
	}

	effectiveSlaveID := probe.SlaveID
	if effectiveSlaveID == 0 && slave != nil && slave.SlaveID != 0 {
		effectiveSlaveID = slave.SlaveID
	}
	if effectiveSlaveID < 0 || effectiveSlaveID > 255 {
		log.Printf("Device %s: healthcheck %s invalid slave_id=%d", devName, probeName, effectiveSlaveID)
		return false
	}

	functionCode := probe.FunctionCode
	if functionCode == 0 {
		functionCode = 3
	}

	words := probe.Words
	if words <= 0 {
		words = 1
	}

	attempts := probe.Retries + 1
	if attempts < 1 {
		attempts = 1
	}

	defaultTimeout := session.Timeout()
	if probe.TimeoutMs > 0 {
		session.SetTimeout(time.Duration(probe.TimeoutMs) * time.Millisecond)
	}
	defer func() {
		session.SetTimeout(defaultTimeout)
	}()

	oldSlaveID := session.SlaveID()
	session.SetSlaveID(byte(effectiveSlaveID))
	defer func() {
		session.SetSlaveID(oldSlaveID)
	}()

	reg := Register{
		Register:     probe.Register,
		FunctionCode: functionCode,
		Words:        words,
	}

	// A closed connection tells nothing about the slave, so it does not use up
	// an attempt of the probe until the retries of the device run out.
	closed := 0
	for attempt := 1; attempt <= attempts; attempt++ {
		_, err := ReadRegisters(client, reg, probe.Offset)
		for closedByPeer(err) && closed < dev.ReadRetryCount(err) {
			closed++
			_, err = ReadRegisters(client, reg, probe.Offset)
		}
		if err != nil {
			log.Printf("Device %s: healthcheck %s attempt=%d/%d failed: %v", devName, probeName, attempt, attempts, err)
			continue
		}
		log.Printf("Device %s: healthcheck %s passed at attempt=%d/%d", devName, probeName, attempt, attempts)
		return true
	}

	return false
}
