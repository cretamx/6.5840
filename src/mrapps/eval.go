package main

//
// an LLM evaluation "plugin" for MapReduce.
//
// go build -buildmode=plugin eval.go
//
// Each input file is a shard of test cases, one JSON object per line.
// Map asks the model each question and grades the answer.
// Reduce turns the grades into a score per category.
//
// The model here is a stand-in that needs no network or API key.
// To evaluate a real one, replace askModel and change modelName.
//

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"6.5840/mr"
)

const (
	modelName = "fake-calculator"
	cacheDir  = "eval-cache"
	callLog   = "eval-calls.log" // one line per model call, to see what retries cost
)

type evalCase struct {
	ID       string `json:"id"`
	Category string `json:"category"`
	Prompt   string `json:"prompt"`
	Expected string `json:"expected"`
}

func Map(filename string, contents string) []mr.KeyValue {
	kva := []mr.KeyValue{}
	for _, line := range strings.Split(contents, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var c evalCase
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			log.Fatalf("%v: bad test case %q: %v", filename, line, err)
		}

		answer, err := cachedAnswer(c.Prompt)
		if err != nil {
			log.Fatalf("%v: case %v: %v", filename, c.ID, err)
		}

		grade := "fail"
		if strings.TrimSpace(answer) == c.Expected {
			grade = "pass"
		} else {
			kva = append(kva, mr.KeyValue{Key: "wrong/" + c.ID,
				Value: fmt.Sprintf("%v = %v, model said %v", c.Prompt, c.Expected, answer)})
		}
		kva = append(kva, mr.KeyValue{Key: "score/" + c.Category, Value: grade})
		kva = append(kva, mr.KeyValue{Key: "score/overall", Value: grade})
	}
	return kva
}

func Reduce(key string, values []string) string {
	if strings.HasPrefix(key, "wrong/") {
		sort.Strings(values)
		return strings.Join(values, "; ")
	}
	passed := 0
	for _, v := range values {
		if v == "pass" {
			passed++
		}
	}
	return fmt.Sprintf("%d/%d (%.0f%%)", passed, len(values),
		100*float64(passed)/float64(len(values)))
}

// cachedAnswer saves every answer to disk as soon as it arrives.
//
// MapReduce recovers from a crash by running the task again, which assumes
// that running it twice is free and gives the same result. Neither holds for
// a model. With the cache, a retry pays only for the missing answers, and
// every attempt sees the same answer to the same prompt.
func cachedAnswer(prompt string) (string, error) {
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(modelName + "\x00" + prompt))
	path := filepath.Join(cacheDir, fmt.Sprintf("%x", sum))

	if b, err := os.ReadFile(path); err == nil {
		return string(b), nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}

	answer, err := askModel(prompt)
	if err != nil {
		return "", err
	}

	f, err := os.CreateTemp(cacheDir, "tmp-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	_, err = f.WriteString(answer)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", err
	}

	// Link, unlike rename, refuses to replace an existing file. If another
	// worker answered this prompt first, its answer stands and we use it.
	if err := os.Link(f.Name(), path); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", err
	}
	b, err := os.ReadFile(path)
	return string(b), err
}

// askModel pretends to be a slow, unreliable model: it does the arithmetic,
// but is randomly off by one about a fifth of the time.
func askModel(prompt string) (string, error) {
	logCall(prompt)
	time.Sleep(300 * time.Millisecond)

	var a, b int
	var op string
	if _, err := fmt.Sscanf(prompt, "%d %s %d", &a, &op, &b); err != nil {
		return "", fmt.Errorf("fake model can't read %q: %v", prompt, err)
	}
	n := a + b
	if op == "*" {
		n = a * b
	}
	if rand.Intn(5) == 0 {
		n++
	}
	return fmt.Sprint(n), nil
}

func logCall(prompt string) {
	f, err := os.OpenFile(callLog, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	fmt.Fprintln(f, prompt)
}
