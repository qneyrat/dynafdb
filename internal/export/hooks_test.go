package export

// SetFileCache replaces the cache of open source objects (tests: size 0
// makes every import step reopen its object and skip the rows already
// imported, as a worker taking a task over does).
func SetFileCache(s *Service, size int) { s.files = newFileCache(size) }
