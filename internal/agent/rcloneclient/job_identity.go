package rcloneclient

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
)

type jobIdentity JobStatus

// Scan the top-level object without accumulating output, including large
// strings. Unmarshal the identity fields with the standard JSON decoder.
func (j *jobIdentity) decodeRCResponse(body io.Reader) error {
	*j = jobIdentity{}
	return readJobJSONObject(body, func(r *bufio.Reader, name string) error {
		var field any
		switch name {
		case "id":
			field = &j.ID
		case "executeId":
			field = &j.ExecuteID
		case "group":
			field = &j.Group
		}
		value, err := readJobJSONValue(r, field != nil)
		if err != nil || field == nil {
			return err
		}
		return json.Unmarshal(value, field)
	})
}

type jobListObservation struct {
	JobList
	includeIDs bool
}

func (l *jobListObservation) decodeRCResponse(body io.Reader) error {
	l.JobList = JobList{}
	var sawIDs bool
	if err := readJobJSONObject(body, func(r *bufio.Reader, name string) error {
		switch {
		case name == "jobids" && l.includeIDs:
			sawIDs = true
			var err error
			l.JobIDs, err = readJobIDs(r)
			return err
		case name == "executeId":
			value, err := readJobJSONValue(r, true)
			if err != nil {
				return err
			}
			return json.Unmarshal(value, &l.ExecuteID)
		default:
			_, err := readJobJSONValue(r, false)
			return err
		}
	}); err != nil {
		return err
	}
	if l.includeIDs && !sawIDs {
		return fmt.Errorf("rclone job list is missing jobids")
	}
	return nil
}

func readJobIDs(r *bufio.Reader) ([]int64, error) {
	first, err := readJobJSONByte(r)
	if err != nil {
		return nil, err
	}
	if first == 'n' {
		if err := r.UnreadByte(); err != nil {
			return nil, err
		}
		value, err := readJobJSONValue(r, true)
		if err != nil {
			return nil, err
		}
		if string(value) == "null" {
			return nil, nil
		}
	}
	if first != '[' {
		return nil, fmt.Errorf("expected rclone job ID array")
	}
	var ids []int64
	next, err := readJobJSONByte(r)
	if err != nil || next == ']' {
		return ids, err
	}
	for {
		if len(ids) == maxDiscoveryJobIDs {
			return nil, fmt.Errorf("%w: job list has more than %d IDs", errDiscoveryLimit, maxDiscoveryJobIDs)
		}
		if err := r.UnreadByte(); err != nil {
			return nil, err
		}
		value, err := readJobJSONValue(r, true)
		if err != nil {
			return nil, err
		}
		id, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid rclone job ID: %w", err)
		}
		ids = append(ids, id)
		next, err := readJobJSONByte(r)
		if err != nil || next == ']' {
			return ids, err
		}
		if next != ',' {
			return nil, fmt.Errorf("unexpected separator in rclone job ID array %q", next)
		}
		if _, err := readJobJSONByte(r); err != nil {
			return nil, err
		}
	}
}

func readJobJSONObject(body io.Reader, readField func(*bufio.Reader, string) error) error {
	r := bufio.NewReader(body)
	if err := expectJobJSONByte(r, '{'); err != nil {
		return err
	}
	for {
		key, err := readJobJSONValue(r, true)
		if err != nil {
			return err
		}
		var name string
		if err := json.Unmarshal(key, &name); err != nil {
			return err
		}
		if err := expectJobJSONByte(r, ':'); err != nil {
			return err
		}
		if err := readField(r, name); err != nil {
			return err
		}
		next, err := readJobJSONByte(r)
		if err != nil || next == '}' {
			return err
		}
		if next != ',' {
			return fmt.Errorf("unexpected job JSON separator %q", next)
		}
	}
}

func expectJobJSONByte(r *bufio.Reader, expected byte) error {
	b, err := readJobJSONByte(r)
	if err == nil && b != expected {
		return fmt.Errorf("expected %q in job status JSON, got %q", expected, b)
	}
	return err
}

func readJobJSONByte(r *bufio.Reader) (byte, error) {
	for {
		b, err := r.ReadByte()
		if err != nil || (b != ' ' && b != '\r' && b != '\n' && b != '\t') {
			return b, err
		}
	}
}

func readJobJSONValue(r *bufio.Reader, retain bool) ([]byte, error) {
	const maxIdentityFieldBytes = 16 << 10
	var value, delimiters []byte
	var quoted, escaped, started bool
	b, err := readJobJSONByte(r)
	for err == nil {
		if !quoted && len(delimiters) == 0 && (b == ',' || b == '}' || b == ']' || b == ':' || b == ' ' || b == '\n' || b == '\r' || b == '\t') {
			if !started {
				return nil, fmt.Errorf("missing job status JSON value")
			}
			return value, r.UnreadByte()
		}
		if retain {
			if len(value) == maxIdentityFieldBytes {
				return nil, fmt.Errorf("job status identity field exceeds %d bytes", maxIdentityFieldBytes)
			}
			value = append(value, b)
		}
		if quoted {
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				quoted = false
				if len(delimiters) == 0 {
					return value, nil
				}
			}
		} else {
			switch b {
			case '"':
				quoted = true
			case '{', '[':
				if len(delimiters) == 10000 {
					return nil, fmt.Errorf("job status JSON nesting exceeds limit")
				}
				delimiters = append(delimiters, b)
			case '}', ']':
				if len(delimiters) == 0 || (b == '}') != (delimiters[len(delimiters)-1] == '{') {
					return nil, fmt.Errorf("mismatched job status JSON delimiter %q", b)
				}
				delimiters = delimiters[:len(delimiters)-1]
				if len(delimiters) == 0 {
					return value, nil
				}
			}
		}
		started = true
		b, err = r.ReadByte()
	}
	return nil, err
}
