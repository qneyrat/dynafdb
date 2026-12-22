package export

// Support for several cells (package placement, P6).

// PageToken is the NextToken of ListExports and ListImports that resumes
// after the export or import ID id (IDs start with their creation time in
// milliseconds, newID). Positions do not depend on the cell: package
// placement merges the pages of several cells and gives this token.
func PageToken(id string) string {
	var ms int64
	if len(id) >= 14 {
		for _, c := range id[:14] {
			if c < '0' || c > '9' {
				break
			}
			ms = ms*10 + int64(c-'0')
		}
	}
	return pageToken(ms, id)
}
