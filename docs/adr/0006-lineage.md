# Isolate variants and retain repeated runs

Shared working copies allow concurrent edits to leak between variants. Give each variant a local branch and worktree, each run a unique output path, and preserve parent and original baseline references. This uses additional disk but supports independent repeats.
