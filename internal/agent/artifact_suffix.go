package agent

// artifactSuffix identifies a file the Agent is still writing, before it is
// renamed into place.
//
// It exists because the obvious name for this -- ".partial" -- is already taken
// by a different layer. rclone's --partial-suffix defaults to ".partial" and
// this repo does not override it, while copyInventoryFile hands rclone a
// DESTINATION whose name already ends in the Agent's temp suffix:
//
//	partial := output + "." + uuid.NewString() + artifactSuffix
//	e.copyFile(ctx, fs, path, filepath.Dir(partial), filepath.Base(partial))
//
// With both layers spelling it the same way, one transfer produces a file named
//
//	inventory.raw.txt.<uuid>.partial.partial
//
// and nothing in that name says which half is the Agent's file and which is
// rclone's in-progress target. Two different kinds of "not finished yet" under
// one word is exactly what makes an incident take an extra hour to read.
//
// With this suffix the two layers stay separable:
//
//	inventory.raw.txt.<uuid>.inprogress         Agent's half-written file
//	inventory.raw.txt.<uuid>.inprogress.partial rclone's own in-progress target
//
// Not ".tmp" either: that reads as disposable scratch, but these files are the
// resume state (see export_attrs.go). Deleting one silently throws away hours
// of a manifest build rather than a temp buffer.
const artifactSuffix = ".inprogress"

// artifactTmpGlob is the pattern a temp file created by os.CreateTemp leaves
// behind: os.CreateTemp(dir, base+artifactTmpGlob) yields base+".inprogress-1234".
const artifactTmpGlob = artifactSuffix + "-*"
