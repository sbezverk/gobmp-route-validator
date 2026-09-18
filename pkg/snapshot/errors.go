package snapshot

import "errors"

var (
	// SnapshotErrInvalidSourceType is returned when the source type is invalid
	SnapshotErrInvalidSourceType = errors.New("invalid source type")
	// SnapshotErrInvalidSourceFormat is returned when the source format is invalid
	SnapshotErrInvalidSourceFormat = errors.New("invalid source format")
	// SnapshotErrInvalidSourceURL is returned when the source URL is invalid
	SnapshotErrInvalidSourceURL = errors.New("invalid source URL")
	// SnapshotErrInvalidSourceFile is returned when the source file is invalid
	SnapshotErrInvalidSourceFile = errors.New("invalid source file")
)
