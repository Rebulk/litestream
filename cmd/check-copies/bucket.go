package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/superfly/ltx"
)

// bucket reads Litestream's files. It has no method that writes, and its HTTP
// client refuses to send anything but GET and HEAD.
type bucket struct {
	s3     *s3.Client
	name   string
	read   atomic.Int64 // bytes of file contents
	gets   atomic.Int64
	lists  atomic.Int64
	secret []string // never printed, not even inside an error
}

type readOnlyTransport struct{ next http.RoundTripper }

func (t readOnlyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		return nil, fmt.Errorf("refused: this program only reads, and does not send %s", req.Method)
	}
	return t.next.RoundTrip(req)
}

// newBucket takes the login from the environment and from nowhere else.
func newBucket(name, region, endpoint string) (*bucket, error) {
	id, key := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
	if id == "" || key == "" {
		return nil, errors.New("set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY to a login that can only read")
	}
	token := os.Getenv("AWS_SESSION_TOKEN")

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 64
	transport.WriteBufferSize, transport.ReadBufferSize = 4<<10, 16<<10
	transport.ResponseHeaderTimeout = time.Minute
	// Built by hand: the SDK's loader would also look for a login in files.
	cfg := aws.Config{
		Region:     region,
		HTTPClient: &http.Client{Transport: readOnlyTransport{transport}},
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: id, SecretAccessKey: key, SessionToken: token}, nil
		}),
	}
	b := &bucket{name: name, secret: []string{id, key, token}}
	b.s3 = s3.NewFromConfig(cfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
			o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		}
	})
	return b, nil
}

// explain returns a short reason without the login.
func (b *bucket) explain(err error) string {
	var api smithy.APIError
	if errors.As(err, &api) {
		return "storage says " + api.ErrorCode()
	}
	s := err.Error()
	for _, secret := range b.secret {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "***")
		}
	}
	return s
}

var levelDir = regexp.MustCompile(`^000[0-9]$`)

// databases returns every folder below prefix that holds Litestream's folders,
// which are named after the levels 0 to 9.
func (b *bucket) databases(ctx context.Context, prefix string) (names []string, err error) {
	var walk func(prefix string, depth int) error
	walk = func(prefix string, depth int) error {
		var dirs []string
		p := s3.NewListObjectsV2Paginator(b.s3, &s3.ListObjectsV2Input{Bucket: &b.name, Prefix: &prefix, Delimiter: aws.String("/")})
		for p.HasMorePages() {
			b.lists.Add(1)
			page, err := p.NextPage(ctx)
			if err != nil {
				return err
			}
			for _, c := range page.CommonPrefixes {
				dirs = append(dirs, aws.ToString(c.Prefix))
			}
		}
		for _, dir := range dirs {
			if !levelDir.MatchString(path.Base(dir)) {
				continue
			}
			// A database could have such a name too, so look for a file.
			b.lists.Add(1)
			page, err := b.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: &b.name, Prefix: &dir, Delimiter: aws.String("/"), MaxKeys: aws.Int32(1)})
			if err != nil {
				return err
			}
			if len(page.Contents) > 0 {
				names = append(names, strings.TrimSuffix(prefix, "/"))
				return nil
			}
		}
		if depth == 0 {
			return nil
		}
		for _, dir := range dirs {
			if err := walk(dir, depth-1); err != nil {
				return err
			}
		}
		return nil
	}
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	err = walk(prefix, 3)
	sort.Strings(names)
	return names, err
}

// file is one of Litestream's files. Its pages are the changes of the
// transactions min to max, or the whole database if min is 1.
type file struct {
	level    int
	min, max ltx.TXID
	size     int64
	created  time.Time
}

// files lists a level in order of min, from the first file with min >= from up
// to the last one with min <= to.
func (b *bucket) files(ctx context.Context, db string, level int, from, to ltx.TXID) (a []file, err error) {
	prefix := fmt.Sprintf("%s/%04x/", db, level)
	in := &s3.ListObjectsV2Input{Bucket: &b.name, Prefix: &prefix}
	if from > 1 {
		in.StartAfter = aws.String(prefix + from.String())
	}
	p := s3.NewListObjectsV2Paginator(b.s3, in)
	for p.HasMorePages() {
		b.lists.Add(1)
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, o := range page.Contents {
			min, max, err := ltx.ParseFilename(path.Base(aws.ToString(o.Key)))
			if err != nil {
				continue
			} else if min > to {
				return a, nil
			}
			a = append(a, file{level, min, max, aws.ToInt64(o.Size), aws.ToTime(o.LastModified).UTC()})
		}
	}
	return a, nil
}

// opener reads the files of one database.
type opener struct {
	*bucket
	db string
}

// OpenLTXFile implements internal.LTXFileOpener.
func (o opener) OpenLTXFile(ctx context.Context, level int, min, max ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	in := &s3.GetObjectInput{Bucket: &o.name, Key: aws.String(fmt.Sprintf("%s/%04x/%s", o.db, level, ltx.FormatFilename(min, max)))}
	if size > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-%d", offset, offset+size-1))
	} else if offset > 0 {
		in.Range = aws.String(fmt.Sprintf("bytes=%d-", offset))
	}
	o.gets.Add(1)
	out, err := o.s3.GetObject(ctx, in)
	if err != nil {
		return nil, err
	}
	return &countingReader{out.Body, &o.read}, nil
}

type countingReader struct {
	io.ReadCloser
	n *atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.n.Add(int64(n))
	return n, err
}
