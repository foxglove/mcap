package ros

import (
	"bytes"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/foxglove/mcap/go/mcap"
	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDB3MCAPConversion(t *testing.T) {
	cases := []struct {
		assertion            string
		inputFile            string
		searchDir            string
		expectedTopic        string
		expectedSchemaName   string
		expectedMessageCount int
	}{
		{
			"galactic bag",
			"../../testdata/db3/chatter.db3",
			"./testdata/galactic",
			"/chatter",
			"std_msgs/msg/String",
			7,
		},
		{
			"eloquent bag",
			"../../testdata/db3/eloquent-twist.db3",
			"./testdata/eloquent",
			"/turtle1/cmd_vel",
			"geometry_msgs/msg/Twist",
			4,
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			buf := &bytes.Buffer{}
			db, err := sql.Open("sqlite3", c.inputFile)
			require.NoError(t, err)
			opts := &mcap.WriterOptions{
				IncludeCRC:  true,
				Chunked:     true,
				ChunkSize:   1024,
				Compression: "lz4",
			}

			err = DB3ToMCAP(buf, db, opts, []string{c.searchDir})
			require.NoError(t, err)

			reader, err := mcap.NewReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)

			info, err := reader.Info()
			require.NoError(t, err)
			assert.Equal(t, uint64(c.expectedMessageCount), info.Statistics.MessageCount)
			assert.Len(t, info.Channels, 1)
			assert.Equal(t, c.expectedTopic, info.Channels[1].Topic)
			messageCount := 0
			it, err := reader.Messages(mcap.WithTopics([]string{c.expectedTopic}))
			require.NoError(t, err)
			for {
				schema, channel, message, err := it.NextInto(nil)
				if err != nil {
					if errors.Is(err, io.EOF) {
						break
					}
					t.Errorf("failed to pull message from serialized file: %s", err)
				}
				require.NotEmpty(t, message.Data)
				assert.Equal(t, c.expectedTopic, channel.Topic)
				assert.Equal(t, c.expectedSchemaName, schema.Name)
				messageCount++
			}
			assert.Equal(t, c.expectedMessageCount, messageCount)
		})
	}
}

func TestSkipsMessagesOnNonMessageTopics(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	defer db.Close()
	for _, stmt := range []string{
		`CREATE TABLE topics(id INTEGER PRIMARY KEY, name TEXT NOT NULL, type TEXT NOT NULL,
			serialization_format TEXT NOT NULL, offered_qos_profiles TEXT NOT NULL)`,
		`CREATE TABLE messages(id INTEGER PRIMARY KEY, topic_id INTEGER NOT NULL,
			timestamp INTEGER NOT NULL, data BLOB NOT NULL)`,
		`INSERT INTO topics VALUES(1, '/chatter', 'std_msgs/msg/String', 'cdr', '')`,
		`INSERT INTO topics VALUES(2, '/fibonacci/_action/feedback',
			'example_interfaces/action/Fibonacci_FeedbackMessage', 'cdr', '')`,
		`INSERT INTO messages VALUES(1, 1, 1, x'000100000600000068656c6c6f00')`,
		`INSERT INTO messages VALUES(2, 2, 2, x'00010000')`,
	} {
		_, err := db.Exec(stmt)
		require.NoError(t, err)
	}

	buf := &bytes.Buffer{}
	err = DB3ToMCAP(buf, db, &mcap.WriterOptions{Chunked: true}, []string{"./testdata/galactic"})
	require.NoError(t, err)

	reader, err := mcap.NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	info, err := reader.Info()
	require.NoError(t, err)
	assert.Equal(t, uint64(1), info.Statistics.MessageCount)
	assert.Len(t, info.Channels, 1)
	assert.Equal(t, "/chatter", info.Channels[1].Topic)
}

func TestDB3ToMCAPReportsErrorsWhileClosing(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	defer db.Close()
	for _, stmt := range []string{
		`CREATE TABLE topics(id INTEGER PRIMARY KEY, name TEXT NOT NULL, type TEXT NOT NULL,
			serialization_format TEXT NOT NULL)`,
		`CREATE TABLE messages(id INTEGER PRIMARY KEY, topic_id INTEGER NOT NULL,
			timestamp INTEGER NOT NULL, data BLOB NOT NULL)`,
		`INSERT INTO topics VALUES(1, '/chatter', 'std_msgs/msg/String', 'cdr')`,
		`INSERT INTO messages VALUES(1, 1, 1, zeroblob(1024))`,
	} {
		_, err := db.Exec(stmt)
		require.NoError(t, err)
	}

	// The only chunk is smaller than the chunk size, so it is first written on close.
	err = DB3ToMCAP(
		&fullWriter{remaining: 512}, db, &mcap.WriterOptions{Chunked: true}, []string{"./testdata/galactic"},
	)
	require.ErrorIs(t, err, errOutputFull)
}

func TestReportsErrorsWhileReadingMessages(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "corrupt.db3")
	db, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	_, err = db.Exec(`
	create table topics (
		id integer primary key,
		name text not null,
		type text not null,
		serialization_format text not null
	);
	create table messages (
		id integer primary key,
		topic_id integer not null,
		timestamp integer not null,
		data blob not null
	);
	create index timestamp_idx on messages (timestamp asc);
	insert into topics values (1, '/descriptor', 'example_msgs/msg/Descriptor', 'cdr');
	`)
	require.NoError(t, err)
	for i := 0; i < 100; i++ {
		_, err = db.Exec(`insert into messages values (?, 1, ?, zeroblob(1000))`, i, i)
		require.NoError(t, err)
	}
	var pageSize, pageCount int64
	require.NoError(t, db.QueryRow(`pragma page_size`).Scan(&pageSize))
	require.NoError(t, db.QueryRow(`pragma page_count`).Scan(&pageCount))
	require.NoError(t, db.Close())

	// Overwrite the last page, which holds the most recent messages.
	f, err := os.OpenFile(dbPath, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt(bytes.Repeat([]byte{0xff}, int(pageSize)), (pageCount-1)*pageSize)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	db, err = sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	defer db.Close()
	messages := 0
	err = DB3ToMCAP(
		&bytes.Buffer{},
		db,
		&mcap.WriterOptions{},
		[]string{"./testdata/get_schema_workspace"},
		func([]byte) error {
			messages++
			return nil
		},
	)
	require.Error(t, err, "conversion reported success after %d of 100 messages", messages)
}

func TestMergesNonNewlineDelimitedSchemas(t *testing.T) {
	schemas, err := getSchemas(
		[]string{"./testdata/galactic"},
		[]string{"package_a/msg/NoNewline"})
	require.NoError(t, err)
	schema := schemas["package_a/msg/NoNewline"]
	expected := `
string data
package_b/NoNewline SpaceMe
package_b/TypeB FancyType
================================================================================
MSG: package_b/NoNewline
string data
================================================================================
MSG: package_b/TypeB
int32 foo
`
	assert.Equal(t, strings.TrimSpace(expected), strings.TrimSpace(string(schema)))
}

func TestBoundedFields(t *testing.T) {
	schemas, err := getSchemas([]string{"./testdata/galactic"}, []string{"package_a/msg/BoundedField"})
	require.NoError(t, err)
	assert.Len(t, schemas, 1)
	schema := schemas["package_a/msg/BoundedField"]
	expectedSchema := `
# Bounded field examples from
# https://docs.ros.org/en/humble/Concepts/About-ROS-Interfaces.html

int32[] unbounded_integer_array
int32[5] five_integers_array
int32[<=5] up_to_five_integers_array

string string_of_unbounded_size
string<=10 up_to_ten_characters_string

string[<=5] up_to_five_unbounded_strings
string<=10[] unbounded_array_of_string_up_to_ten_characters_each
string<=10[<=5] up_to_five_strings_up_to_ten_characters_each

package_b/TypeB[<=10]
================================================================================
MSG: package_b/TypeB
int32 foo
`
	assert.Equal(t, strings.TrimSpace(expectedSchema), strings.TrimSpace(string(schema)))
}

func TestSchemaComposition(t *testing.T) {
	t.Run("schema dependencies are resolved", func(t *testing.T) {
		schemas, err := getSchemas([]string{"./testdata/galactic"}, []string{"package_a/msg/TypeA"})
		require.NoError(t, err)

		schema := schemas["package_a/msg/TypeA"]
		expectedSchema := `
string data
package_b/TypeB FancyType
================================================================================
MSG: package_b/TypeB
int32 foo
`
		assert.Equal(t, strings.TrimSpace(expectedSchema), strings.TrimSpace(string(schema)))
	})
}

func TestMessageTopicRegex(t *testing.T) {
	cases := []struct {
		assertion string
		input     string
		match     bool
	}{
		{
			"message topic",
			"turtlesim/msg/Pose",
			true,
		},
		{
			"message topic",
			"action_msgs/msg/GoalStatusArray",
			true,
		},
		{
			"action topic",
			"action_msgs/action/GoalStatusArray",
			false,
		},
	}
	for _, c := range cases {
		t.Run(c.assertion, func(t *testing.T) {
			assert.Equal(t, c.match, messageTopicRegex.MatchString(c.input))
		})
	}
}

func TestSchemaFinding(t *testing.T) {
	cases := []struct {
		rosType         string
		expectedContent string
		err             error
	}{
		{
			"example_msgs/msg/Descriptor",
			"# is a descriptor\n",
			nil,
		},
		{
			"example_msgs/msg/CustomSubdirectory",
			"# is in a custom subdirectory\n",
			nil,
		},
		{
			"example_msgs/msg/NotHereAtAll",
			"",
			errSchemaNotFound,
		},
	}
	for _, c := range cases {
		content, err := getSchema(c.rosType, []string{"./testdata/get_schema_workspace"})
		assert.Equal(t, c.err, err)
		assert.Equal(t, c.expectedContent, string(content))
	}
}

func TestSchemaDeduplication(t *testing.T) {
	t.Run("schema dependencies are resolved and subtypes deduplicated", func(t *testing.T) {
		schemas, err := getSchemas([]string{"./testdata/duplicate_typedefinition"}, []string{"example_msgs/msg/Parent"})
		require.NoError(t, err)

		schema := schemas["example_msgs/msg/Parent"]
		expectedSchema := `
example_msgs/Descriptor descriptor
example_msgs/OtherDescriptor other_msg_with_descriptor
================================================================================
MSG: example_msgs/Descriptor
# is a descriptor
================================================================================
MSG: example_msgs/OtherDescriptor
example_msgs/Descriptor descriptor
`
		assert.Equal(t, strings.TrimSpace(expectedSchema), strings.TrimSpace(string(schema)))
	})
}
