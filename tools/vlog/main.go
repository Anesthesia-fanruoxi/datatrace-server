// vlog 是 DataTrace 的轻量 VictoriaLogs 查询工具。
// 只负责封装常用 LogsQL 查询与表格输出，不包含业务判断逻辑。
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"
)

const defaultVLogsURL = "http://192.168.7.2:19428"

type options struct {
	since    string
	task     string
	table    string
	level    string
	limit    int
	limitSet bool
	json     bool
	help     bool
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	base := os.Getenv("VLOGS_URL")
	if base == "" {
		base = defaultVLogsURL
	}
	var err error
	switch os.Args[1] {
	case "summary":
		err = cmdSummary(base, os.Args[2:])
	case "errors":
		err = cmdErrors(base, os.Args[2:])
	case "task":
		err = cmdTask(base, os.Args[2:])
	case "tail":
		err = cmdTail(base, os.Args[2:])
	case "q":
		err = cmdQuery(base, os.Args[2:])
	case "help", "-h", "--help":
		usage()
		return
	default:
		err = fmt.Errorf("未知子命令: %s", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "错误:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `vlog - DataTrace VictoriaLogs 查询工具

用法:
  vlog summary [--since 1h|24h|YYYY-MM-DD] [--json]
  vlog errors  [--since ...] [--task <id>] [--limit N] [--json]
  vlog task <task_id> [--since ...] [--table db.tbl] [--level error] [--limit N] [--json]
  vlog tail    [--since 5m] [--limit N] [--json]
  vlog q "<LogsQL>" [--limit N] [--json]

环境变量:
  VLOGS_URL    VictoriaLogs 地址，默认 %s
`, defaultVLogsURL)
}

func parseOptions(args []string) ([]string, options, error) {
	var o options
	var positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if arg == "-h" || arg == "--help" {
			o.help = true
			continue
		}
		if !strings.HasPrefix(arg, "-") {
			positional = append(positional, arg)
			continue
		}
		name := strings.TrimLeft(arg, "-")
		value := ""
		hasValue := false
		if idx := strings.IndexByte(name, '='); idx >= 0 {
			value, hasValue = name[idx+1:], true
			name = name[:idx]
		}
		if name == "json" {
			if hasValue {
				b, err := strconv.ParseBool(value)
				if err != nil {
					return nil, o, fmt.Errorf("--json 参数无效: %w", err)
				}
				o.json = b
			} else {
				o.json = true
			}
			continue
		}
		switch name {
		case "since", "task", "table", "level", "limit":
			if !hasValue {
				if i+1 >= len(args) {
					return nil, o, fmt.Errorf("--%s 缺少参数", name)
				}
				i++
				value = args[i]
			}
		default:
			return nil, o, fmt.Errorf("未知参数: %s", arg)
		}
		switch name {
		case "since":
			o.since = value
		case "task":
			o.task = value
		case "table":
			o.table = value
		case "level":
			o.level = value
		case "limit":
			n, err := strconv.Atoi(value)
			if err != nil || n <= 0 {
				return nil, o, fmt.Errorf("--limit 必须为正整数: %s", value)
			}
			o.limit, o.limitSet = n, true
		}
	}
	return positional, o, nil
}

var relativeSince = regexp.MustCompile(`^\d+(s|m|h|d|w)$`)
var dateSince = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)

func timeFilter(since string) (string, error) {
	since = strings.TrimSpace(since)
	if since == "" {
		return "", errors.New("缺少 --since")
	}
	if relativeSince.MatchString(since) || dateSince.MatchString(since) {
		return "_time:" + since, nil
	}
	return "", fmt.Errorf("--since 格式无效（示例: 1h、24h、5m、2026-12-31）: %s", since)
}

func escapeLogsQL(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	return strings.ReplaceAll(value, `"`, `\"`)
}

func fetch(base, query string, limit int) ([]json.RawMessage, error) {
	u, err := url.Parse(strings.TrimRight(base, "/") + "/select/logsql/query")
	if err != nil {
		return nil, err
	}
	params := u.Query()
	params.Set("query", query)
	if limit > 0 {
		params.Set("limit", strconv.Itoa(limit))
	}
	u.RawQuery = params.Encode()

	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Get(u.String())
	if err != nil {
		return nil, fmt.Errorf("连接 VictoriaLogs 失败: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("VictoriaLogs 返回 %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var rows []json.RawMessage
	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadBytes('\n')
		line = bytes.TrimSpace(line)
		if len(line) > 0 {
			cp := append([]byte(nil), line...)
			rows = append(rows, json.RawMessage(cp))
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func parseRows(raw []json.RawMessage) []map[string]string {
	rows := make([]map[string]string, 0, len(raw))
	for _, item := range raw {
		dec := json.NewDecoder(bytes.NewReader(item))
		dec.UseNumber()
		var obj map[string]any
		if dec.Decode(&obj) != nil {
			continue
		}
		row := make(map[string]string, len(obj))
		for k, v := range obj {
			row[k] = valueString(v)
		}
		rows = append(rows, row)
	}
	return rows
}

func valueString(v any) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		return strconv.FormatBool(val)
	default:
		b, _ := json.Marshal(val)
		return string(b)
	}
}

func printJSON(raw []json.RawMessage) {
	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()
	for _, line := range raw {
		out.Write(line)
		out.WriteByte('\n')
	}
}

func printTable(headers []string, rows [][]string) {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, strings.Join(headers, "\t"))
	for _, row := range rows {
		fmt.Fprintln(w, strings.Join(row, "\t"))
	}
	w.Flush()
}

func formatTime(value string) string {
	if value == "" {
		return ""
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return value
	}
	return t.Local().Format("2006-01-02 15:04:05")
}

func compactMessage(value string) string {
	value = strings.Join(strings.Fields(value), " ")
	const maxRunes = 240
	if utf8.RuneCountInString(value) <= maxRunes {
		return value
	}
	runes := []rune(value)
	return string(runes[:maxRunes]) + "…"
}

func printLogRows(rows []map[string]string) {
	headers := []string{"时间", "级别", "KIND", "CATEGORY", "TASK", "表", "消息"}
	out := make([][]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, []string{
			formatTime(r["_time"]),
			strings.ToUpper(r["level"]),
			r["kind"],
			r["category"],
			r["task_id"],
			r["table_name"],
			compactMessage(r["_msg"]),
		})
	}
	printTable(headers, out)
}

func printDynamicRows(raw []json.RawMessage) {
	rows := parseRows(raw)
	if len(rows) == 0 {
		fmt.Println("（无结果）")
		return
	}
	if _, ok := rows[0]["_msg"]; ok {
		printLogRows(rows)
		return
	}
	seen := map[string]bool{}
	for _, row := range rows {
		for k := range row {
			seen[k] = true
		}
	}
	headers := make([]string, 0, len(seen))
	for k := range seen {
		headers = append(headers, k)
	}
	sort.Strings(headers)
	out := make([][]string, 0, len(rows))
	for _, row := range rows {
		line := make([]string, len(headers))
		for i, h := range headers {
			line[i] = compactMessage(row[h])
		}
		out = append(out, line)
	}
	printTable(headers, out)
}

func outputLogs(base, query string, limit int, asJSON bool) error {
	raw, err := fetch(base, query, limit)
	if err != nil {
		return err
	}
	if asJSON {
		printJSON(raw)
		return nil
	}
	if len(raw) == 0 {
		fmt.Println("（无结果）")
		return nil
	}
	printLogRows(parseRows(raw))
	return nil
}

func cmdSummary(base string, args []string) error {
	_, o, err := parseOptions(args)
	if err != nil {
		return err
	}
	if o.help {
		usage()
		return nil
	}
	if o.since == "" {
		o.since = "1h"
	}
	tf, err := timeFilter(o.since)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`{service="datatrace"} %s | stats by (level, kind) count() as c | sort by (c) desc`, tf)
	raw, err := fetch(base, query, 0)
	if err != nil {
		return err
	}
	if o.json {
		printJSON(raw)
		return nil
	}
	rows := parseRows(raw)
	if len(rows) == 0 {
		fmt.Println("（无结果）")
		return nil
	}
	out := make([][]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, []string{strings.ToUpper(r["level"]), r["kind"], r["c"]})
	}
	printTable([]string{"LEVEL", "KIND", "COUNT"}, out)
	return nil
}

func cmdErrors(base string, args []string) error {
	_, o, err := parseOptions(args)
	if err != nil {
		return err
	}
	if o.help {
		usage()
		return nil
	}
	if o.since == "" {
		o.since = "24h"
	}
	if o.limit == 0 {
		o.limit = 50
	}
	tf, err := timeFilter(o.since)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`{service="datatrace"} %s level:error`, tf)
	if o.task != "" {
		query += fmt.Sprintf(` task_id:"%s"`, escapeLogsQL(o.task))
	}
	query += fmt.Sprintf(` | sort by (_time) desc | limit %d`, o.limit)
	return outputLogs(base, query, o.limit, o.json)
}

func cmdTask(base string, args []string) error {
	pos, o, err := parseOptions(args)
	if err != nil {
		return err
	}
	if o.help {
		usage()
		return nil
	}
	taskID := o.task
	if taskID == "" && len(pos) > 0 {
		taskID = pos[0]
	}
	if taskID == "" {
		return errors.New("缺少 task_id，用法: vlog task <task_id>")
	}
	if o.since == "" {
		o.since = "24h"
	}
	if o.limit == 0 {
		o.limit = 200
	}
	tf, err := timeFilter(o.since)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`{service="datatrace"} task_id:"%s" %s`, escapeLogsQL(taskID), tf)
	if o.table != "" {
		query += fmt.Sprintf(` table_name:"%s"`, escapeLogsQL(o.table))
	}
	if o.level != "" {
		query += " level:" + escapeLogsQL(o.level)
	}
	query += fmt.Sprintf(` | sort by (_time) desc | limit %d`, o.limit)
	return outputLogs(base, query, o.limit, o.json)
}

func cmdTail(base string, args []string) error {
	_, o, err := parseOptions(args)
	if err != nil {
		return err
	}
	if o.help {
		usage()
		return nil
	}
	if o.since == "" {
		o.since = "5m"
	}
	if o.limit == 0 {
		o.limit = 50
	}
	tf, err := timeFilter(o.since)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`{service="datatrace"} %s | sort by (_time) desc | limit %d`, tf, o.limit)
	return outputLogs(base, query, o.limit, o.json)
}

func cmdQuery(base string, args []string) error {
	pos, o, err := parseOptions(args)
	if err != nil {
		return err
	}
	if o.help {
		usage()
		return nil
	}
	query := strings.TrimSpace(strings.Join(pos, " "))
	if query == "" {
		return errors.New("缺少 LogsQL，用法: vlog q \"<LogsQL>\"")
	}
	raw, err := fetch(base, query, func() int {
		if o.limitSet {
			return o.limit
		}
		return 0
	}())
	if err != nil {
		return err
	}
	if o.json {
		printJSON(raw)
		return nil
	}
	if len(raw) == 0 {
		fmt.Println("（无结果）")
		return nil
	}
	printDynamicRows(raw)
	return nil
}
