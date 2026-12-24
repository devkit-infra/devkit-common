package zlog

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Field is one key with its value, made by Str, Int, Float, Bool, Dur, Time,
// Err, Any or Secret. A color method makes it stand out on the console:
//
//	zlog.Info("player login", zlog.Int("uid", uid), zlog.Int("age", 15).Blue())
//
// The color exists on a colored console only: JSON records and consoles with
// NO_COLOR set are the same with or without it.
type Field struct {
	z     zap.Field
	color fieldColor
}

type fieldColor uint8

const (
	noColor fieldColor = iota
	red
	green
	yellow
	blue
	purple
	cyan
	gray
)

var fieldColorCodes = [...]string{
	red:    "\x1b[31m",
	green:  "\x1b[32m",
	yellow: "\x1b[33m",
	blue:   "\x1b[34m",
	// Not one of the 8 basic colors: their "magenta" is a pink in most themes.
	// This is color 135 (#af5fff) of the 256-color palette.
	purple: "\x1b[38;5;135m",
	cyan:   "\x1b[36m",
	gray:   ansiDim,
}

func (f Field) Red() Field    { f.color = red; return f }
func (f Field) Green() Field  { f.color = green; return f }
func (f Field) Yellow() Field { f.color = yellow; return f }
func (f Field) Blue() Field   { f.color = blue; return f }
func (f Field) Purple() Field { f.color = purple; return f }
func (f Field) Cyan() Field   { f.color = cyan; return f }
func (f Field) Gray() Field   { f.color = gray; return f }

// coloredField tells the console encoder the color and then adds the field
// as usual. zap hands encoders the fields one by one with no room for
// anything but key and value, hence the detour through an inlined object.
type coloredField Field

func (c coloredField) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	ce, ok := enc.(*consoleEncoder)
	if !ok || !ce.color {
		c.z.AddTo(enc)
		return nil
	}
	ce.fieldColor = fieldColorCodes[c.color]
	before := ce.buf.Len()
	c.z.AddTo(enc)
	ce.fieldColor = ""
	if ce.buf.Len() > before { // nothing, when the value went below the record
		ce.buf.AppendString(ansiReset)
	}
	return nil
}

// The keys that a record has of its own. The identity keys are there in JSON
// only, keyStack only where Options.Stacktrace asks for it.
const (
	keyTime    = "time"
	keyLevel   = "level"
	keyCaller  = "caller"
	keyMsg     = "msg"
	keyStack   = "stack"
	keyService = "service"
	keyEnv     = "env"
	keyHost    = "host"
	keyVersion = "version"

	clashPrefix = "fields."
)

// fieldKey returns the key a field is written under. "level" is the obvious
// name for the level of a player, and zap writes whatever it is given: the
// JSON record would have "level" twice. Parsers then keep the last one, so
// that the record is no longer found by its level, or, like Elasticsearch,
// refuse the record. Such a field becomes "fields.level", which is what logrus
// does. The console shows the same name, so that it is known before anybody
// searches for it in a collector.
func fieldKey(k string) string {
	switch k {
	case keyTime, keyLevel, keyCaller, keyMsg, keyStack, keyService, keyEnv, keyHost, keyVersion:
		return clashPrefix + k
	}
	return k
}

// zap returns what is written with a record: the fields of With and those of
// the call. Of two fields with the same key the later one is kept, because a
// record with the key twice is what collectors refuse; see fieldKey. The
// fields of With are already free of duplicates.
func (c *core) zap(fields []Field) []zap.Field {
	if len(c.added)+len(fields) == 0 {
		return nil
	}
	out := make([]zap.Field, 0, len(c.added)+len(fields))
	for i, k := range c.addedKeys {
		if k == "" || !hasKey(fields, k) {
			out = append(out, c.added[i])
		}
	}
	for i, f := range fields {
		if f.z.Key == "" || !hasKey(fields[i+1:], f.z.Key) {
			out = append(out, c.convert(f))
		}
	}
	return out
}

func hasKey(fields []Field, k string) bool {
	for i := range fields {
		if fields[i].z.Key == k {
			return true
		}
	}
	return false
}

// convert makes a field ready to be written. Only a colored console pays for
// colors.
func (c *core) convert(f Field) zap.Field {
	f.z.Key = fieldKey(f.z.Key)
	if c.maxField > 0 {
		f.z = clipField(f.z, c.maxField)
	}
	if f.color != noColor && c.colored {
		return zap.Inline(coloredField(f))
	}
	return f.z
}

// clip cuts s to max bytes, at a character boundary, and says so.
func clip(s string, max int) string {
	if len(s) <= max {
		return s
	}
	cut := max
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + truncated(len(s))
}

func truncated(size int) string { return "...(truncated, " + strconv.Itoa(size) + " bytes)" }

func (c *core) clip(msg string) string {
	if c.maxField <= 0 {
		return msg
	}
	return clip(msg, c.maxField)
}

// clipField limits the kinds of field that can be of any size. A value that is
// written as JSON is encoded here to find out, and handed on in that form so
// that it is not encoded twice.
//
// Finding out runs the value's own Error, String or MarshalJSON, which can
// panic: the usual one is a nil pointer inside an error that is not nil. A log
// call must not, so such a field goes on as it came, and the record has what it
// has without a limit, "<nil>" or "PANIC=...".
func clipField(z zap.Field, max int) (out zap.Field) {
	defer func() {
		if recover() != nil {
			out = z
		}
	}()
	switch z.Type {
	case zapcore.StringType:
		z.String = clip(z.String, max)
	case zapcore.BinaryType:
		// Written as base64, four characters for three bytes.
		if b := z.Interface.([]byte); base64.StdEncoding.EncodedLen(len(b)) > max {
			return zap.String(z.Key, base64.StdEncoding.EncodeToString(b[:max/4*3])+truncated(len(b)))
		}
	case zapcore.ErrorType:
		err := z.Interface.(error)
		msg := err.Error()
		if len(msg) > max {
			return zap.String(z.Key, clip(msg, max))
		}
		// zap adds "errVerbose" for an error that has a longer form, usually
		// one with the stack of every place that wrapped it.
		if _, ok := err.(fmt.Formatter); ok {
			if verbose := fmt.Sprintf("%+v", err); len(verbose) > max {
				z.Interface = clippedError{msg, clip(verbose, max)}
			}
		}
	case zapcore.StringerType:
		if str := z.Interface.(fmt.Stringer).String(); len(str) > max {
			return zap.String(z.Key, clip(str, max))
		}
	case zapcore.ArrayMarshalerType, zapcore.ObjectMarshalerType:
		// Encoded only to be measured: the console writes these its own way.
		if text := fieldJSON(z); len(text) > max {
			return zap.String(z.Key, clip(text, max))
		}
	case zapcore.ReflectType:
		b, err := json.Marshal(z.Interface)
		if err != nil {
			return z
		}
		if len(b) > max {
			return zap.String(z.Key, clip(string(b), max))
		}
		if _, ok := z.Interface.(Blocker); ok {
			return z // the console still has to ask it for its lines
		}
		z.Interface = json.RawMessage(b)
	}
	return z
}

// clippedError is an error whose long form is over the limit and whose message
// is not.
type clippedError struct{ msg, verbose string }

func (e clippedError) Error() string              { return e.msg }
func (e clippedError) Format(s fmt.State, _ rune) { io.WriteString(s, e.verbose) }

// valueEncoder writes a field the way a JSON record does, and nothing else.
var valueEncoder = func() zapcore.Encoder {
	c := jsonEncoderConfig()
	c.LevelKey, c.MessageKey, c.SkipLineEnding = "", "", true
	return zapcore.NewJSONEncoder(c)
}()

// fieldJSON returns the value of a field as a JSON record has it. It is zap's
// encoder that is asked, because json.Marshal refuses values zap can write (NaN)
// and writes others differently (a duration).
func fieldJSON(z zap.Field) string {
	z.Key = ""
	buf, err := valueEncoder.EncodeEntry(zapcore.Entry{}, []zap.Field{z})
	if err != nil {
		return ""
	}
	defer buf.Free()
	return strings.TrimSuffix(strings.TrimPrefix(buf.String(), `{"":`), "}")
}

type integer interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~uintptr
}

type float interface{ ~float32 | ~float64 }

// Str is a string field. It also takes types whose underlying type is string,
// such as type State string.
func Str[T ~string](key string, v T) Field { return Field{z: zap.String(key, string(v))} }

// Int is an integer field for every integer type, so the caller does not have
// to know whether an id is an int, an int32 or an int64.
func Int[T integer](key string, v T) Field {
	if v > 0 && uint64(v) > math.MaxInt64 {
		return Field{z: zap.Uint64(key, uint64(v))}
	}
	return Field{z: zap.Int64(key, int64(v))}
}

// Float is a floating-point field for float32 and float64. A float32 is kept
// as one: converted to float64, 0.1 would print as 0.10000000149011612.
func Float[T float](key string, v T) Field {
	if unsafe.Sizeof(v) == 4 {
		return Field{z: zap.Float32(key, float32(v))}
	}
	return Field{z: zap.Float64(key, float64(v))}
}

func Bool(key string, v bool) Field { return Field{z: zap.Bool(key, v)} }

// Dur is a duration field, printed as "1.5s".
func Dur(key string, v time.Duration) Field { return Field{z: zap.Duration(key, v)} }

func Time(key string, v time.Time) Field { return Field{z: zap.Time(key, v)} }

// Err is the error of a record, always under the key "err" so that one query
// finds the errors of every service. A nil error adds no field. On the console
// it is red unless given another color.
func Err(err error) Field { return Field{z: zap.NamedError("err", err), color: red} }

// Secret is a field whose value must not be in the logs: a password, a token,
// a card number. It is written as "***"; the value is taken so that the call
// reads like any other and then dropped.
//
// Mind Any: zlog.Any("req", req) writes the whole request, the password in it
// included. Log the fields that are wanted instead.
func Secret(key string, _ any) Field { return Field{z: zap.String(key, "***")} }

// Blocker is implemented by a value that reads better as lines of its own than
// as one long key=value: the keys of a configuration that changed, the
// instances of a service. Passed to Any, the console prints what LogBlock
// returns below the record, like a stack; JSON gets the value itself, as
// json.Marshal writes it, so that a collector can still query it.
//
// colored says whether the console takes colors: only then may the text carry
// them, for which fmt.Sprint(zlog.Green("+")) and friends are enough. An empty
// text leaves the value to be written as JSON on the console as well. The type
// must not also be a fmt.Stringer or an error, which Any writes as a string.
type Blocker interface {
	LogBlock(colored bool) string
}

// Any is a field for everything else: structs, slices, maps, or a value whose
// type the caller does not want to look up. Values zap has no typed field for
// are rendered as JSON. A value wrapped in a color, zlog.Blue(v), gives the
// field that color.
func Any(key string, v any) Field {
	if ca, ok := v.(coloredArg); ok {
		return Field{z: zap.Any(key, ca.v), color: ca.color}
	}
	return Field{z: zap.Any(key, v)}
}
