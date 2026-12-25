package vmagent

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// ExtractTar extracts a tar stream into destDir, creating destDir if needed
// and rejecting any path traversal attempts outside destDir.
func ExtractTar(destDir string, r io.Reader) error {
	if strings.TrimSpace(destDir) == "" {
		return fmt.Errorf("destDir must not be empty")
	}
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return fmt.Errorf("resolve destDir: %w", err)
	}
	if err := os.MkdirAll(absDest, 0o755); err != nil {
		return fmt.Errorf("mkdir %q: %w", absDest, err)
	}

	tr := tar.NewReader(r)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read tar header: %w", err)
		}

		cleanName := filepath.Clean(hdr.Name)
		if cleanName == "." || cleanName == "" {
			continue
		}
		targetPath, err := safeJoin(absDest, cleanName)
		if err != nil {
			return err
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			mode := fs.FileMode(hdr.Mode) & 0o777
			if mode == 0 {
				mode = 0o755
			}
			if err := os.MkdirAll(targetPath, mode); err != nil {
				return fmt.Errorf("mkdir %q: %w", targetPath, err)
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
				return fmt.Errorf("mkdir parent %q: %w", targetPath, err)
			}
			// Remove existing file/symlink so we don't write through a pre-existing symlink.
			_ = os.Remove(targetPath)
			mode := fs.FileMode(hdr.Mode) & 0o777
			if mode == 0 {
				mode = 0o644
			}
			f, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return fmt.Errorf("create %q: %w", targetPath, err)
			}
			if _, err := io.Copy(f, tr); err != nil {
				_ = f.Close()
				return fmt.Errorf("write %q: %w", targetPath, err)
			}
			if err := f.Close(); err != nil {
				return fmt.Errorf("close %q: %w", targetPath, err)
			}
			if !hdr.ModTime.IsZero() {
				_ = os.Chtimes(targetPath, hdr.ModTime, hdr.ModTime)
			}
		case tar.TypeSymlink:
			if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
				return fmt.Errorf("mkdir parent %q: %w", targetPath, err)
			}
			_ = os.Remove(targetPath)
			if err := os.Symlink(hdr.Linkname, targetPath); err != nil {
				return fmt.Errorf("symlink %q -> %q: %w", targetPath, hdr.Linkname, err)
			}
		case tar.TypeLink:
			linkTarget, err := safeJoin(absDest, filepath.Clean(hdr.Linkname))
			if err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
				return fmt.Errorf("mkdir parent %q: %w", targetPath, err)
			}
			_ = os.Remove(targetPath)
			if err := os.Link(linkTarget, targetPath); err != nil {
				return fmt.Errorf("hardlink %q -> %q: %w", targetPath, linkTarget, err)
			}
		case tar.TypeXHeader, tar.TypeXGlobalHeader, tar.TypeGNULongName, tar.TypeGNULongLink:
			continue
		}
	}
}

// ArchiveTar streams a tar archive of srcPath into w.
// If srcPath is a directory, its contents are archived relative to srcPath.
// If srcPath is a single file or symlink, it is archived under its basename.
// Returns os.ErrNotExist if srcPath does not exist.
func ArchiveTar(srcPath string, w io.Writer) error {
	if strings.TrimSpace(srcPath) == "" {
		return fmt.Errorf("srcPath must not be empty")
	}
	info, err := os.Lstat(srcPath)
	if err != nil {
		return err
	}

	tw := tar.NewWriter(w)
	defer tw.Close()

	if !info.IsDir() {
		return writeTarEntry(tw, srcPath, filepath.Base(srcPath), info)
	}

	return filepath.WalkDir(srcPath, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcPath, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		fi, err := os.Lstat(path)
		if err != nil {
			return err
		}
		return writeTarEntry(tw, path, filepath.ToSlash(rel), fi)
	})
}

func writeTarEntry(tw *tar.Writer, fullPath, tarName string, info fs.FileInfo) error {
	var linkTarget string
	if info.Mode()&os.ModeSymlink != 0 {
		var err error
		linkTarget, err = os.Readlink(fullPath)
		if err != nil {
			return err
		}
	}
	hdr, err := tar.FileInfoHeader(info, linkTarget)
	if err != nil {
		return err
	}
	hdr.Name = tarName
	if info.IsDir() && !strings.HasSuffix(hdr.Name, "/") {
		hdr.Name += "/"
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return nil
	}
	f, err := os.Open(fullPath)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(tw, f)
	return err
}

func safeJoin(base, rel string) (string, error) {
	if filepath.IsAbs(rel) {
		rel = strings.TrimPrefix(rel, string(filepath.Separator))
	}
	target := filepath.Join(base, rel)
	relCheck, err := filepath.Rel(base, target)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("tar entry %q escapes destination directory", rel)
	}
	return target, nil
}
