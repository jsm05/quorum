package vfs

// OSFS is the real filesystem, rooted at a directory.
type OSFS struct {
	root string
}

// NewOSFS returns an FS whose paths are relative to root.
func NewOSFS(root string) *OSFS { return &OSFS{root: root} }

func (o *OSFS) Create(name string) (File, error)     { panic("not implemented") }
func (o *OSFS) OpenAppend(name string) (File, error) { panic("not implemented") }
func (o *OSFS) Open(name string) (File, error)       { panic("not implemented") }
func (o *OSFS) Remove(name string) error             { panic("not implemented") }
func (o *OSFS) Rename(oldname, newname string) error { panic("not implemented") }
func (o *OSFS) List(dir string) ([]string, error)    { panic("not implemented") }
func (o *OSFS) MkdirAll(dir string) error            { panic("not implemented") }
func (o *OSFS) SyncDir(dir string) error             { panic("not implemented") }
