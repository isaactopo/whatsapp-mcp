package main

import (
	"archive/zip"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxDocumentText = 60_000   // characters handed to the model
	maxDocumentRead = 20 << 20 // bytes read from any one part, against zip bombs
)

// documentText extracts the readable text of a document. PDFs need pdftotext (poppler);
// everything else is read here.
func documentText(ctx context.Context, path string) (string, error) {
	var text string
	var err error
	switch ext := strings.ToLower(filepath.Ext(path)); ext {
	case ".pdf":
		text, err = runTool(ctx, "pdftotext", "-layout", "-enc", "UTF-8", path, "-")
		if err == nil && strings.TrimSpace(text) == "" {
			err = errors.New("the PDF has no text layer (scanned)")
		}
	case ".docx", ".pptx", ".xlsx":
		text, err = officeText(path, ext)
	default:
		var f *os.File
		if f, err = os.Open(path); err != nil {
			return "", err
		}
		defer f.Close()
		var data []byte
		if data, err = io.ReadAll(io.LimitReader(f, maxDocumentText*4)); err != nil {
			return "", err
		}
		for i := 0; i < utf8.UTFMax && len(data) > 0 && !utf8.Valid(data); i++ {
			data = data[:len(data)-1] // the cut may have split a character
		}
		if !utf8.Valid(data) || strings.ContainsRune(string(data), 0) {
			return "", fmt.Errorf("%s files are not readable as text", ext)
		}
		text = string(data)
	}
	if err != nil {
		return "", err
	}
	text = strings.TrimSpace(text)
	if r := []rune(text); len(r) > maxDocumentText {
		text = string(r[:maxDocumentText]) + "\n[… truncated: open the file at path for the rest]"
	}
	return text, nil
}

func officeText(path, ext string) (string, error) {
	z, err := zip.OpenReader(path)
	if err != nil {
		return "", err
	}
	defer z.Close()
	files := map[string]*zip.File{}
	var parts []string
	for _, f := range z.File {
		files[f.Name] = f
		switch {
		case ext == ".pptx" && strings.HasPrefix(f.Name, "ppt/slides/slide"), ext == ".xlsx" && strings.HasPrefix(f.Name, "xl/worksheets/sheet"):
			parts = append(parts, f.Name)
		}
	}
	if ext == ".docx" {
		parts = []string{"word/document.xml"}
	}
	number := func(s string) int {
		n, _ := strconv.Atoi(strings.Map(func(r rune) rune {
			if r >= '0' && r <= '9' {
				return r
			}
			return -1
		}, filepath.Base(s)))
		return n
	}
	sort.Slice(parts, func(i, j int) bool { return number(parts[i]) < number(parts[j]) })
	var shared []string
	if f := files["xl/sharedStrings.xml"]; ext == ".xlsx" && f != nil {
		var cur strings.Builder
		if err := walkXML(f, func(name string, _ []xml.Attr) {
			if name == "/si" {
				shared = append(shared, cur.String())
				cur.Reset()
			}
		}, func(in, text string) {
			if in == "t" {
				cur.WriteString(text)
			}
		}); err != nil {
			return "", err
		}
	}
	var b strings.Builder
	for i, name := range parts {
		f := files[name]
		if f == nil {
			return "", errors.New("not a valid Office file")
		}
		if ext != ".docx" {
			fmt.Fprintf(&b, "\n--- %s %d ---\n", map[string]string{".pptx": "slide", ".xlsx": "sheet"}[ext], i+1)
		}
		cellType := ""
		err := walkXML(f, func(name string, attrs []xml.Attr) {
			switch name {
			case "c":
				cellType = ""
				for _, a := range attrs {
					if a.Name.Local == "t" {
						cellType = a.Value
					}
				}
			case "/p", "/row", "br":
				b.WriteByte('\n')
			case "/c", "tab", "/tc":
				b.WriteByte('\t')
			}
		}, func(in, text string) {
			switch {
			case in == "v" && cellType == "s":
				if n, err := strconv.Atoi(text); err == nil && n >= 0 && n < len(shared) {
					b.WriteString(shared[n])
				}
			case in == "t" || in == "v":
				b.WriteString(text)
			}
		})
		if err != nil {
			return "", err
		}
		if b.Len() > maxDocumentText*4 {
			break
		}
	}
	return b.String(), nil
}

// walkXML calls tag for every element ("name" and "/name") and text for character data
// with the name of the element it is directly in.
func walkXML(f *zip.File, tag func(name string, attrs []xml.Attr), text func(in, s string)) error {
	r, err := f.Open()
	if err != nil {
		return err
	}
	defer r.Close()
	d := xml.NewDecoder(io.LimitReader(r, maxDocumentRead))
	in := ""
	for {
		t, err := d.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch t := t.(type) {
		case xml.StartElement:
			in = t.Name.Local
			tag(in, t.Attr)
		case xml.EndElement:
			in = ""
			tag("/"+t.Name.Local, nil)
		case xml.CharData:
			text(in, string(t))
		}
	}
}
