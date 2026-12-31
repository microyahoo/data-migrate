package agentcontract

// ListManifestEmptyMessage is the BuildListManifest failure for a source that
// holds no files. The Server matches it to finish an empty scan as completed
// instead of failing it, so both sides must use this exact text.
const ListManifestEmptyMessage = "source listing produced no files"

// ManifestOperationID fences cancellation to one immutable producer version.
// A delayed cancellation from an earlier import must not cancel its retry.
func ManifestOperationID(taskID, version string) string {
	return taskID + "/" + version
}
