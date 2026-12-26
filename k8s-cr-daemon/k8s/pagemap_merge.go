package k8s

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	criuImgCommonMagic uint32 = 0x54564319
	criuPagemapMagic   uint32 = 0x56084025

	peParent  uint32 = 1 << 0
	peLazy    uint32 = 1 << 1
	pePresent uint32 = 1 << 2

	criuPageSize uint64 = 4096
)

type pagemapHead struct {
	pagesID uint32
}

type pagemapEntry struct {
	vaddr         uint64
	compatNrPages uint32
	inParent      bool
	flags         uint32
	nrPages       uint64
}

func (e pagemapEntry) effectiveNrPages() uint64 {
	if e.nrPages > 0 {
		return e.nrPages
	}
	return uint64(e.compatNrPages)
}

func (e pagemapEntry) isInParent() bool {
	return e.inParent || (e.flags&peParent) != 0
}

// PageSlice represents a contiguous range of page bytes to copy from a backing
// CRIU pages-<id>.img file into the flattened pages-1.img stream.
type PageSlice struct {
	FilePath string
	Offset   int64
	Length   int64
}

// FlattenedPagemap holds the merged single-layer pagemap-<pid>.img bytes and
// the ordered list of backing file slices that compose its pages data.
type FlattenedPagemap struct {
	FileName     string
	PagesID      uint32
	PagemapBytes []byte
	Slices       []PageSlice
	TotalBytes   int64
}

// readVarint decodes a protobuf base-128 varint from b.
func readVarint(b []byte) (uint64, int, error) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, 0, fmt.Errorf("invalid protobuf varint")
	}
	return v, n, nil
}

func appendVarint(dst []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(dst, tmp[:n]...)
}

func skipField(b []byte, wireType uint64) (int, error) {
	switch wireType {
	case 0: // varint
		_, n, err := readVarint(b)
		return n, err
	case 1: // 64-bit
		if len(b) < 8 {
			return 0, io.ErrUnexpectedEOF
		}
		return 8, nil
	case 2: // length-delimited
		l, n, err := readVarint(b)
		if err != nil {
			return 0, err
		}
		if uint64(len(b)-n) < l {
			return 0, io.ErrUnexpectedEOF
		}
		return n + int(l), nil
	case 5: // 32-bit
		if len(b) < 4 {
			return 0, io.ErrUnexpectedEOF
		}
		return 4, nil
	default:
		return 0, fmt.Errorf("unsupported protobuf wire type %d", wireType)
	}
}

func decodePagemapHead(raw []byte) (pagemapHead, error) {
	var h pagemapHead
	for len(raw) > 0 {
		tag, n, err := readVarint(raw)
		if err != nil {
			return h, err
		}
		raw = raw[n:]
		fieldNum := tag >> 3
		wireType := tag & 7
		if fieldNum == 1 && wireType == 0 {
			v, m, err := readVarint(raw)
			if err != nil {
				return h, err
			}
			h.pagesID = uint32(v)
			raw = raw[m:]
		} else {
			m, err := skipField(raw, wireType)
			if err != nil {
				return h, err
			}
			raw = raw[m:]
		}
	}
	return h, nil
}

func encodePagemapHead(pagesID uint32) []byte {
	var b []byte
	b = appendVarint(b, (1<<3)|0)
	b = appendVarint(b, uint64(pagesID))
	return b
}

func decodePagemapEntry(raw []byte) (pagemapEntry, error) {
	var e pagemapEntry
	for len(raw) > 0 {
		tag, n, err := readVarint(raw)
		if err != nil {
			return e, err
		}
		raw = raw[n:]
		fieldNum := tag >> 3
		wireType := tag & 7
		if wireType == 0 {
			v, m, err := readVarint(raw)
			if err != nil {
				return e, err
			}
			raw = raw[m:]
			switch fieldNum {
			case 1:
				e.vaddr = v
			case 2:
				e.compatNrPages = uint32(v)
			case 3:
				e.inParent = v != 0
			case 4:
				e.flags = uint32(v)
			case 5:
				e.nrPages = v
			}
		} else {
			m, err := skipField(raw, wireType)
			if err != nil {
				return e, err
			}
			raw = raw[m:]
		}
	}
	return e, nil
}

func encodePagemapEntry(vaddr, nrPages uint64, flags uint32) []byte {
	var b []byte
	// field 1: vaddr (uint64)
	b = appendVarint(b, (1<<3)|0)
	b = appendVarint(b, vaddr)
	// field 2: compat_nr_pages (uint32) — CRIU writes 0 when nr_pages is set
	b = appendVarint(b, (2<<3)|0)
	b = appendVarint(b, 0)
	// field 4: flags (uint32)
	b = appendVarint(b, (4<<3)|0)
	b = appendVarint(b, uint64(flags))
	// field 5: nr_pages (uint64)
	b = appendVarint(b, (5<<3)|0)
	b = appendVarint(b, nrPages)
	return b
}

func parsePagemapFile(path string) (pagemapHead, []pagemapEntry, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return pagemapHead{}, nil, fmt.Errorf("read pagemap %s: %w", path, err)
	}
	if len(data) < 8 {
		return pagemapHead{}, nil, fmt.Errorf("pagemap %s too short (%d bytes)", path, len(data))
	}
	m1 := binary.LittleEndian.Uint32(data[0:4])
	m2 := binary.LittleEndian.Uint32(data[4:8])
	pos := 8
	if m1 == criuImgCommonMagic && m2 == criuPagemapMagic {
		pos = 8
	} else if m1 == criuPagemapMagic {
		pos = 4
	} else {
		return pagemapHead{}, nil, fmt.Errorf("unexpected pagemap magic in %s: 0x%x 0x%x", path, m1, m2)
	}

	readRec := func() ([]byte, bool, error) {
		if pos == len(data) {
			return nil, false, nil
		}
		if pos+4 > len(data) {
			return nil, false, io.ErrUnexpectedEOF
		}
		sz := int(binary.LittleEndian.Uint32(data[pos : pos+4]))
		pos += 4
		if pos+sz > len(data) {
			return nil, false, io.ErrUnexpectedEOF
		}
		rec := data[pos : pos+sz]
		pos += sz
		return rec, true, nil
	}

	headRaw, ok, err := readRec()
	if err != nil || !ok {
		return pagemapHead{}, nil, fmt.Errorf("missing pagemap head in %s: %w", path, err)
	}
	head, err := decodePagemapHead(headRaw)
	if err != nil {
		return pagemapHead{}, nil, fmt.Errorf("decode pagemap head in %s: %w", path, err)
	}

	var entries []pagemapEntry
	for {
		rec, ok, err := readRec()
		if err != nil {
			return head, nil, fmt.Errorf("read pagemap entry in %s: %w", path, err)
		}
		if !ok {
			break
		}
		e, err := decodePagemapEntry(rec)
		if err != nil {
			return head, nil, fmt.Errorf("decode pagemap entry in %s: %w", path, err)
		}
		entries = append(entries, e)
	}
	return head, entries, nil
}

type layerInterval struct {
	vaddr    uint64
	endVaddr uint64
	inParent bool
	filePath string
	offset   int64
}

type parsedLayer struct {
	dir       string
	intervals []layerInterval
}

func loadLayerForPagemap(dir, pagemapName string) (*parsedLayer, error) {
	pmPath := filepath.Join(dir, pagemapName)
	head, entries, err := parsePagemapFile(pmPath)
	if err != nil {
		return nil, err
	}
	pagesPath := filepath.Join(dir, fmt.Sprintf("pages-%d.img", head.pagesID))
	intervals := make([]layerInterval, 0, len(entries))
	var localOffset int64
	for _, e := range entries {
		nr := e.effectiveNrPages()
		if nr == 0 {
			continue
		}
		byteLen := int64(nr * criuPageSize)
		if e.isInParent() {
			intervals = append(intervals, layerInterval{
				vaddr:    e.vaddr,
				endVaddr: e.vaddr + nr*criuPageSize,
				inParent: true,
			})
		} else {
			intervals = append(intervals, layerInterval{
				vaddr:    e.vaddr,
				endVaddr: e.vaddr + nr*criuPageSize,
				inParent: false,
				filePath: pagesPath,
				offset:   localOffset,
			})
			localOffset += byteLen
		}
	}
	sort.Slice(intervals, func(i, j int) bool {
		return intervals[i].vaddr < intervals[j].vaddr
	})
	return &parsedLayer{dir: dir, intervals: intervals}, nil
}

// resolveChainDirs follows the "parent" symlink starting from leafDir back to
// the oldest ancestor, returning directories ordered oldest-first [root, ..., leafDir].
func resolveChainDirs(leafDir string) ([]string, error) {
	var rev []string
	seen := make(map[string]bool)
	cur, err := filepath.Abs(leafDir)
	if err != nil {
		return nil, err
	}
	for {
		if seen[cur] {
			return nil, fmt.Errorf("cycle detected in CRIU parent chain at %s", cur)
		}
		seen[cur] = true
		rev = append(rev, cur)

		parentLink := filepath.Join(cur, "parent")
		target, err := os.Readlink(parentLink)
		if err != nil {
			if os.IsNotExist(err) {
				break
			}
			return nil, fmt.Errorf("readlink %s: %w", parentLink, err)
		}
		if !filepath.IsAbs(target) {
			target = filepath.Join(cur, target)
		}
		cur = filepath.Clean(target)
	}
	// reverse to oldest-first
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

func resolveRange(layers []*parsedLayer, layerIdx int, startVaddr, endVaddr uint64, out *[]PageSlice) error {
	if layerIdx < 0 {
		return fmt.Errorf("unmapped parent page range [0x%x, 0x%x): exhausted parent chain", startVaddr, endVaddr)
	}
	ivs := layers[layerIdx].intervals
	// binary search first interval with endVaddr > startVaddr
	idx := sort.Search(len(ivs), func(i int) bool {
		return ivs[i].endVaddr > startVaddr
	})
	cur := startVaddr
	for cur < endVaddr {
		if idx >= len(ivs) || ivs[idx].vaddr > cur {
			return fmt.Errorf("missing page range [0x%x, 0x%x) in layer %s", cur, endVaddr, layers[layerIdx].dir)
		}
		iv := ivs[idx]
		segEnd := iv.endVaddr
		if segEnd > endVaddr {
			segEnd = endVaddr
		}
		if iv.inParent {
			if err := resolveRange(layers, layerIdx-1, cur, segEnd, out); err != nil {
				return err
			}
		} else {
			off := iv.offset + int64(cur-iv.vaddr)
			length := int64(segEnd - cur)
			// Coalesce adjacent contiguous slices from the same backing file
			if n := len(*out); n > 0 && (*out)[n-1].FilePath == iv.filePath && (*out)[n-1].Offset+(*out)[n-1].Length == off {
				(*out)[n-1].Length += length
			} else {
				*out = append(*out, PageSlice{
					FilePath: iv.filePath,
					Offset:   off,
					Length:   length,
				})
			}
		}
		cur = segEnd
		idx++
	}
	return nil
}

// FlattenPagemapChain merges an incremental CRIU pagemap-<pid>.img chain ending
// at leafDir into a single self-contained pagemap-<pid>.img + ordered PageSlices.
func FlattenPagemapChain(leafDir, pagemapName string) (*FlattenedPagemap, error) {
	chainDirs, err := resolveChainDirs(leafDir)
	if err != nil {
		return nil, err
	}

	leafHead, leafEntries, err := parsePagemapFile(filepath.Join(leafDir, pagemapName))
	if err != nil {
		return nil, err
	}

	// Load parent layers (all except leaf, which we iterate in its original order)
	var parentLayers []*parsedLayer
	for i := 0; i < len(chainDirs)-1; i++ {
		pl, err := loadLayerForPagemap(chainDirs[i], pagemapName)
		if err != nil {
			// If a process was spawned after an earlier pre-dump, that layer won't have its pagemap.
			if os.IsNotExist(err) {
				parentLayers = append(parentLayers, &parsedLayer{dir: chainDirs[i]})
				continue
			}
			return nil, err
		}
		parentLayers = append(parentLayers, pl)
	}

	leafPagesPath := filepath.Join(leafDir, fmt.Sprintf("pages-%d.img", leafHead.pagesID))
	var slices []PageSlice
	var totalBytes int64
	var localOffset int64

	var pmBuf bytes.Buffer
	_ = binary.Write(&pmBuf, binary.LittleEndian, criuImgCommonMagic)
	_ = binary.Write(&pmBuf, binary.LittleEndian, criuPagemapMagic)
	headBytes := encodePagemapHead(leafHead.pagesID)
	_ = binary.Write(&pmBuf, binary.LittleEndian, uint32(len(headBytes)))
	pmBuf.Write(headBytes)

	for _, e := range leafEntries {
		nr := e.effectiveNrPages()
		if nr == 0 {
			continue
		}
		byteLen := int64(nr * criuPageSize)
		if e.isInParent() {
			if err := resolveRange(parentLayers, len(parentLayers)-1, e.vaddr, e.vaddr+nr*criuPageSize, &slices); err != nil {
				return nil, fmt.Errorf("flatten %s: %w", pagemapName, err)
			}
		} else {
			if n := len(slices); n > 0 && slices[n-1].FilePath == leafPagesPath && slices[n-1].Offset+slices[n-1].Length == localOffset {
				slices[n-1].Length += byteLen
			} else {
				slices = append(slices, PageSlice{
					FilePath: leafPagesPath,
					Offset:   localOffset,
					Length:   byteLen,
				})
			}
			localOffset += byteLen
		}
		totalBytes += byteLen

		// Emit flattened entry: always PE_PRESENT (clearing PE_PARENT and PE_LAZY)
		entBytes := encodePagemapEntry(e.vaddr, nr, pePresent)
		_ = binary.Write(&pmBuf, binary.LittleEndian, uint32(len(entBytes)))
		pmBuf.Write(entBytes)
	}

	return &FlattenedPagemap{
		FileName:     pagemapName,
		PagesID:      leafHead.pagesID,
		PagemapBytes: pmBuf.Bytes(),
		Slices:       slices,
		TotalBytes:   totalBytes,
	}, nil
}

// StreamPageSlices copies all backing PageSlices sequentially into dst using a
// pooled file-descriptor cache (one open *os.File per backing pages-*.img).
func StreamPageSlices(dst io.Writer, slices []PageSlice) error {
	files := make(map[string]*os.File)
	defer func() {
		for _, f := range files {
			_ = f.Close()
		}
	}()

	buf := make([]byte, 4*1024*1024)
	for _, s := range slices {
		f, ok := files[s.FilePath]
		if !ok {
			var err error
			f, err = os.Open(s.FilePath)
			if err != nil {
				return fmt.Errorf("open backing pages file %s: %w", s.FilePath, err)
			}
			files[s.FilePath] = f
		}
		if _, err := f.Seek(s.Offset, io.SeekStart); err != nil {
			return fmt.Errorf("seek %s to %d: %w", s.FilePath, s.Offset, err)
		}
		if _, err := io.CopyBuffer(dst, io.LimitReader(f, s.Length), buf); err != nil {
			return fmt.Errorf("stream %s [%d:+%d]: %w", s.FilePath, s.Offset, s.Length, err)
		}
	}
	return nil
}
