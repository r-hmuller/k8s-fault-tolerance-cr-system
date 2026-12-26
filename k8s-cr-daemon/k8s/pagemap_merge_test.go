package k8s

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func writeTestPagemap(t *testing.T, dir, name string, pagesID uint32, entries []pagemapEntry) {
	t.Helper()
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, criuImgCommonMagic)
	_ = binary.Write(&buf, binary.LittleEndian, criuPagemapMagic)
	hb := encodePagemapHead(pagesID)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(len(hb)))
	buf.Write(hb)
	for _, e := range entries {
		var eb []byte
		eb = appendVarint(eb, (1<<3)|0)
		eb = appendVarint(eb, e.vaddr)
		eb = appendVarint(eb, (2<<3)|0)
		eb = appendVarint(eb, uint64(e.compatNrPages))
		if e.inParent {
			eb = appendVarint(eb, (3<<3)|0)
			eb = appendVarint(eb, 1)
		}
		eb = appendVarint(eb, (4<<3)|0)
		eb = appendVarint(eb, uint64(e.flags))
		eb = appendVarint(eb, (5<<3)|0)
		eb = appendVarint(eb, e.nrPages)
		_ = binary.Write(&buf, binary.LittleEndian, uint32(len(eb)))
		buf.Write(eb)
	}
	if err := os.WriteFile(filepath.Join(dir, name), buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
}

func makePage(fill byte) []byte {
	return bytes.Repeat([]byte{fill}, int(criuPageSize))
}

func TestFlattenPagemapChainThreeLayers(t *testing.T) {
	root := t.TempDir()
	pre1 := filepath.Join(root, "pre1")
	mid := filepath.Join(root, "mid")
	finalDir := filepath.Join(root, "final")
	for _, d := range []string{pre1, mid, finalDir} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	// pre1 has 4 pages at 0x1000..0x5000: [A, B, C, D]
	writeTestPagemap(t, pre1, "pagemap-1.img", 1, []pagemapEntry{
		{vaddr: 0x1000, nrPages: 4, flags: pePresent},
	})
	var p1 bytes.Buffer
	p1.Write(makePage('A'))
	p1.Write(makePage('B'))
	p1.Write(makePage('C'))
	p1.Write(makePage('D'))
	if err := os.WriteFile(filepath.Join(pre1, "pages-1.img"), p1.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}

	// mid dirties page 1 (0x2000 -> 'X'), others in parent
	if err := os.Symlink("../pre1", filepath.Join(mid, "parent")); err != nil {
		t.Fatal(err)
	}
	writeTestPagemap(t, mid, "pagemap-1.img", 1, []pagemapEntry{
		{vaddr: 0x1000, nrPages: 1, flags: peParent},
		{vaddr: 0x2000, nrPages: 1, flags: pePresent},
		{vaddr: 0x3000, nrPages: 2, flags: peParent},
	})
	if err := os.WriteFile(filepath.Join(mid, "pages-1.img"), makePage('X'), 0600); err != nil {
		t.Fatal(err)
	}

	// final dirties page 3 (0x4000 -> 'Z') and adds new page 4 (0x5000 -> 'W'),
	// pages 0..2 (0x1000..0x4000) come from parent (which splits across pre1 and mid!)
	if err := os.Symlink("../mid", filepath.Join(finalDir, "parent")); err != nil {
		t.Fatal(err)
	}
	writeTestPagemap(t, finalDir, "pagemap-1.img", 1, []pagemapEntry{
		{vaddr: 0x1000, nrPages: 3, flags: peParent},
		{vaddr: 0x4000, nrPages: 2, flags: pePresent | peLazy},
	})
	var pFinal bytes.Buffer
	pFinal.Write(makePage('Z'))
	pFinal.Write(makePage('W'))
	if err := os.WriteFile(filepath.Join(finalDir, "pages-1.img"), pFinal.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}

	flat, err := FlattenPagemapChain(finalDir, "pagemap-1.img")
	if err != nil {
		t.Fatalf("FlattenPagemapChain failed: %v", err)
	}
	if flat.TotalBytes != 5*int64(criuPageSize) {
		t.Fatalf("expected 5 pages (%d bytes), got %d", 5*criuPageSize, flat.TotalBytes)
	}

	var out bytes.Buffer
	if err := StreamPageSlices(&out, flat.Slices); err != nil {
		t.Fatalf("StreamPageSlices failed: %v", err)
	}
	got := out.Bytes()
	wantChars := []byte{'A', 'X', 'C', 'Z', 'W'}
	for i, ch := range wantChars {
		page := got[i*int(criuPageSize) : (i+1)*int(criuPageSize)]
		if !bytes.Equal(page, makePage(ch)) {
			t.Fatalf("page %d mismatch: got 0x%x want %c", i, page[0], ch)
		}
	}

	// Verify flattened pagemap parses cleanly with zero PE_PARENT entries
	tmpPM := filepath.Join(root, "flat-pagemap-1.img")
	if err := os.WriteFile(tmpPM, flat.PagemapBytes, 0600); err != nil {
		t.Fatal(err)
	}
	head, entries, err := parsePagemapFile(tmpPM)
	if err != nil {
		t.Fatalf("parsePagemapFile on flattened output failed: %v", err)
	}
	if head.pagesID != 1 {
		t.Fatalf("expected pagesID=1, got %d", head.pagesID)
	}
	var totalPages uint64
	for _, e := range entries {
		if e.isInParent() {
			t.Fatalf("flattened entry still marked in_parent: %+v", e)
		}
		if e.flags != pePresent {
			t.Fatalf("expected flags=PE_PRESENT, got %d", e.flags)
		}
		totalPages += e.effectiveNrPages()
	}
	if totalPages != 5 {
		t.Fatalf("expected 5 total pages in flattened pagemap, got %d", totalPages)
	}
}
