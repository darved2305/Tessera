package coordinator

import (
	"regexp"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	tesserav1 "github.com/darved2305/Tessera/api/v1"
)

const (
	maxModels       = 64
	maxSlots        = 1024
	maxDetailLength = 512
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func parseRegistration(request *tesserav1.ConnectRequest) (registration, error) {
	register := request.GetRegister()
	if register == nil {
		return registration{}, status.Error(codes.InvalidArgument, "the first message must be a registration")
	}
	if register.ProtocolVersion != tesserav1.ProtocolVersion {
		return registration{}, status.Errorf(codes.FailedPrecondition, "protocol version %d is not supported, this coordinator uses %d",
			register.ProtocolVersion, tesserav1.ProtocolVersion)
	}
	if !identifier.MatchString(register.WorkerId) || !identifier.MatchString(register.InstanceId) {
		return registration{}, status.Error(codes.InvalidArgument, "worker and instance identifiers must be 1 to 64 letters, digits, dots, dashes or underscores")
	}
	if register.ConnectionAttempt == 0 || request.Sequence == 0 {
		return registration{}, status.Error(codes.InvalidArgument, "connection attempt and sequence start at one")
	}
	if register.Hardware == nil || register.Runtime == nil {
		return registration{}, status.Error(codes.InvalidArgument, "hardware and runtime are required")
	}
	if err := validateStatus(register.Status); err != nil {
		return registration{}, err
	}
	return registration{
		worker:    workerID(register.WorkerId),
		instance:  instanceID(register.InstanceId),
		attempt:   register.ConnectionAttempt,
		simulated: register.Simulated,
		hardware:  register.Hardware,
		runtime:   register.Runtime,
		status:    register.Status,
	}, nil
}

func validateStatus(reported *tesserav1.WorkerStatus) error {
	switch {
	case reported == nil || reported.Health == tesserav1.RuntimeHealth_RUNTIME_HEALTH_UNSPECIFIED:
		return status.Error(codes.InvalidArgument, "worker status with a runtime health is required")
	case len(reported.Models) > maxModels:
		return status.Errorf(codes.InvalidArgument, "a worker can report at most %d models", maxModels)
	case reported.TotalSlots > maxSlots:
		return status.Errorf(codes.InvalidArgument, "a worker can report at most %d slots", maxSlots)
	case reported.GetBusySlots() > reported.TotalSlots:
		return status.Error(codes.InvalidArgument, "busy slots exceed total slots")
	case len(reported.HealthDetail) > maxDetailLength:
		return status.Errorf(codes.InvalidArgument, "health detail is longer than %d bytes", maxDetailLength)
	default:
		return nil
	}
}
