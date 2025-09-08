package ctprocessor

import (
    "bufio"
    kpgzip "github.com/klauspost/compress/gzip"
    "fmt"
    "io"
    "os"
    "regexp"
    "strconv"
    "strings"
)

// FileHandler handles gzip file operations and line parsing
type FileHandler struct {
    lineRegex *regexp.Regexp
}

// NewFileHandler creates a new FileHandler instance
func NewFileHandler() *FileHandler {
    // Regex to match: sequence_number one_or_more_spaces certificate_data
    lineRegex := regexp.MustCompile(`^(\d+)\s+(.+)$`)
    return &FileHandler{
        lineRegex: lineRegex,
    }
}

// ValidateInputFile checks if the input file exists and is readable
func (fh *FileHandler) ValidateInputFile(filePath string) error {
	if strings.TrimSpace(filePath) == "" {
		return fmt.Errorf("file path cannot be empty")
	}

	info, err := os.Stat(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("file does not exist: %s", filePath)
		}
		return fmt.Errorf("cannot access file %s: %v", filePath, err)
	}

	if info.IsDir() {
		return fmt.Errorf("path is a directory, not a file: %s", filePath)
	}

	if info.Size() == 0 {
		return fmt.Errorf("file is empty: %s", filePath)
	}

	// Try to open the file to check permissions
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("cannot open file %s: %v", filePath, err)
	}
	file.Close()

	return nil
}

// OpenGzipFile opens and decompresses a gzip file, returning a scanner for line-by-line reading
func (fh *FileHandler) OpenGzipFile(filePath string) (*bufio.Scanner, *os.File, *kpgzip.Reader, error) {
	// Open the file
	file, err := os.Open(filePath)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to open file %s: %v", filePath, err)
	}

	// Create gzip reader
    gzipReader, err := kpgzip.NewReader(file)
	if err != nil {
		file.Close()
		return nil, nil, nil, fmt.Errorf("failed to create gzip reader for %s: %v", filePath, err)
	}

	// Create scanner for line-by-line reading
	scanner := bufio.NewScanner(gzipReader)

	// Set a larger buffer size for long certificate lines
	const maxCapacity = 1024 * 1024 // 1MB buffer
	buf := make([]byte, maxCapacity)
	scanner.Buffer(buf, maxCapacity)

	return scanner, file, gzipReader, nil
}

// ParseLine parses a single line from the CT data file
func (fh *FileHandler) ParseLine(line string) (*CertificateEntry, error) {
    // Fast path manual parse to avoid regex overhead
    s := strings.TrimSpace(line)
    if s == "" {
        return nil, fmt.Errorf("line is empty")
    }

    // Find first whitespace separator
    // Expect: <digits><space(s)><base64>
    i := -1
    for idx := 0; idx < len(s); idx++ {
        if s[idx] == ' ' || s[idx] == '\t' {
            i = idx
            break
        }
    }
    if i <= 0 { // no space or starts with space
        // Preserve prior error semantics
        snippet := s
        if len(snippet) > 50 {
            snippet = snippet[:50]
        }
        return nil, fmt.Errorf("line does not match expected format 'sequence_number certificate_data': %s", snippet)
    }

    // Validate that left side is all digits (mirror regex ^\d+)
    numStr := s[:i]
    for k := 0; k < len(numStr); k++ {
        c := numStr[k]
        if c < '0' || c > '9' {
            snippet := s
            if len(snippet) > 50 {
                snippet = snippet[:50]
            }
            return nil, fmt.Errorf("line does not match expected format 'sequence_number certificate_data': %s", snippet)
        }
    }

    // Skip additional spaces/tabs
    j := i
    for j < len(s) && (s[j] == ' ' || s[j] == '\t') {
        j++
    }
    if j >= len(s) {
        return nil, fmt.Errorf("certificate data is empty")
    }

    // Parse sequence number and certificate data
    sequenceNum, _ := strconv.ParseInt(numStr, 10, 64)
    certData := s[j:]

    entry := &CertificateEntry{
        SequenceNumber:  sequenceNum,
        CertificateData: certData,
    }

    if err := entry.Validate(); err != nil {
        return nil, fmt.Errorf("invalid certificate entry: %v", err)
    }

    return entry, nil
}

// ParseLineBytes parses a single line from a CT data file without allocating strings.
// The expected format is: <digits><space(s)><base64>\n
func (fh *FileHandler) ParseLineBytes(b []byte) (seq int64, certBase64 []byte, err error) {
    // Trim spaces and control characters at ends
    // Manually trim right side for speed
    i := len(b) - 1
    for i >= 0 && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') { i-- }
    j := 0
    for j <= i && (b[j] == ' ' || b[j] == '\t') { j++ }
    if j > i { return 0, nil, fmt.Errorf("line is empty") }

    // Find first whitespace separator
    k := j
    for ; k <= i; k++ {
        c := b[k]
        if c == ' ' || c == '\t' { break }
        if c < '0' || c > '9' {
            // Not a digit in sequence field
            end := k + 1
            if end > len(b) { end = len(b) }
            return 0, nil, fmt.Errorf("line does not match expected format 'sequence_number certificate_data': %s", string(b[j:min(k+1, len(b))]))
        }
    }
    if k <= j || k > i { // no space or empty number
        return 0, nil, fmt.Errorf("line does not match expected format 'sequence_number certificate_data': %s", string(b[j:min(j+50, i+1)]))
    }
    // parse number
    var n int64
    for t := j; t < k; t++ { n = n*10 + int64(b[t]-'0') }
    // skip spaces
    u := k
    for u <= i && (b[u] == ' ' || b[u] == '\t') { u++ }
    if u > i { return 0, nil, fmt.Errorf("certificate data is empty") }
    return n, b[u : i+1], nil
}

// ProcessFileLines processes a gzip file line by line, calling the provided handler for each parsed entry
func (fh *FileHandler) ProcessFileLines(filePath string, handler func(*CertificateEntry) error) error {
    // Validate input file
    if err := fh.ValidateInputFile(filePath); err != nil {
        return err
    }

    // Open gzip file
    file, err := os.Open(filePath)
    if err != nil {
        return fmt.Errorf("failed to open file %s: %v", filePath, err)
    }
    defer file.Close()

    gzipReader, err := kpgzip.NewReader(file)
    if err != nil {
        return fmt.Errorf("failed to create gzip reader for %s: %v", filePath, err)
    }
    defer gzipReader.Close()

    // Use a larger buffered reader to speed up line reads
    const readerBufSize = 4 * 1024 * 1024 // 4MB
    br := bufio.NewReaderSize(gzipReader, readerBufSize)

    lineNumber := 0
    for {
        // Read up to and including newline
        bs, err := br.ReadBytes('\n')
        if len(bs) == 0 && err != nil {
            if err == io.EOF {
                break
            }
            return fmt.Errorf("error reading file %s: %v", filePath, err)
        }

        // Trim trailing CR/LF
        s := string(bs)
        s = strings.TrimRight(s, "\r\n")
        if len(s) == 0 {
            if err == io.EOF {
                break
            }
            continue
        }

        lineNumber++

        // Parse the line
        entry, perr := fh.ParseLine(s)
        if perr != nil {
            return fmt.Errorf("error parsing line %d: %v", lineNumber, perr)
        }

        // Call the handler
        if herr := handler(entry); herr != nil {
            return fmt.Errorf("error processing line %d: %v", lineNumber, herr)
        }

        if err == io.EOF {
            break
        }
    }

    return nil
}

// CountLines counts the number of lines in a gzip file without processing them
func (fh *FileHandler) CountLines(filePath string) (int64, error) {
	scanner, file, gzipReader, err := fh.OpenGzipFile(filePath)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	defer gzipReader.Close()

	var count int64
	for scanner.Scan() {
		count++
	}

	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("error counting lines in %s: %v", filePath, err)
	}

	return count, nil
}

// min returns the minimum of two integers
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
