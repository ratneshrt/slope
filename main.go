package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/mdp/qrterminal/v3"
	"github.com/zalando/go-keyring"
)

type config struct {
	Hub    string `json:"hub"`
	Token  string `json:"token"`
	Limits limits `json:"limits"`
}

type options struct {
	mode, app, data, configPath, phone string
	hostKey, explicitConfig            bool
}

var appName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$`)

func parseOptions(args []string) (options, error) {
	o := options{mode: "mesh", app: "slope"}
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		o.mode = args[0]
		args = args[1:]
	}
	switch o.mode {
	case "mesh", "stdio", "link", "unlink":
	default:
		return o, errors.New("expected mesh, stdio, link or unlink mode")
	}
	if o.mode == "link" && len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		o.phone, args = args[0], args[1:]
	}
	flags := flag.NewFlagSet("slope", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&o.app, "app", o.app, "application name")
	flags.StringVar(&o.data, "data", "", "private data directory")
	flags.StringVar(&o.configPath, "config", "", "configuration file")
	flags.Bool("lazy", false, "accepted for compatibility")
	flags.BoolVar(&o.hostKey, "host-key", false, "read the key from the stdio startup frame")
	if err := flags.Parse(args); err != nil {
		return o, errors.New("invalid options; see usage in README.md")
	}
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "config" {
			o.explicitConfig = true
		}
	})
	if o.mode == "link" && o.phone == "" && flags.NArg() == 1 {
		o.phone = flags.Arg(0)
	} else if flags.NArg() != 0 {
		return o, errors.New("unexpected positional argument")
	}
	if !appName.MatchString(o.app) || (o.hostKey && o.mode != "stdio") {
		return o, errors.New("invalid application name or host key mode")
	}
	if runtime.GOOS == "android" {
		if o.mode != "stdio" || o.data == "" {
			return o, errors.New("Android requires stdio with a private --data directory")
		}
		o.hostKey = true
	}
	if o.data == "" {
		base := os.Getenv("XDG_DATA_HOME")
		if base == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return o, errors.New("could not locate the data directory; set --data")
			}
			base = filepath.Join(home, ".local", "share")
		}
		o.data = filepath.Join(base, o.app)
	}
	if o.explicitConfig && o.configPath == "" {
		return o, errors.New("empty configuration path")
	}
	if o.configPath == "" && !o.hostKey {
		root, err := os.UserConfigDir()
		if err != nil {
			return o, errors.New("could not locate configuration directory; set --config")
		}
		o.configPath = filepath.Join(root, o.app, "wa.json")
	}
	return o, nil
}

func loadConfig(o options) (config, error) {
	cfg := config{Limits: defaultLimits}
	if o.configPath != "" {
		data, err := os.ReadFile(o.configPath)
		switch {
		case errors.Is(err, os.ErrNotExist) && !o.explicitConfig && o.mode != "mesh":
		case err != nil:
			return cfg, errors.New("could not read configuration")
		default:
			dec := json.NewDecoder(strings.NewReader(string(data)))
			dec.DisallowUnknownFields()
			if dec.Decode(&cfg) != nil || dec.Decode(new(any)) != io.EOF {
				return cfg, errors.New("invalid configuration")
			}
		}
	}
	if !cfg.Limits.valid() {
		return cfg, errors.New("send limits must be positive and at most 3/minute, 30/day and 2 first-time/day")
	}
	if o.mode == "mesh" && (cfg.Token == "" || cfg.Hub == "") {
		return cfg, errors.New("mesh requires a hub URL and token")
	}
	return cfg, nil
}

func getKey(ctx context.Context, o options, input *bufio.Scanner) ([]byte, error) {
	var secret string
	if o.hostKey {
		read := make(chan bool, 1)
		go func() { read <- input.Scan() }()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case ok := <-read:
			if !ok {
				return nil, errors.New("missing host storage key frame")
			}
		}
		var f struct {
			Type string `json:"t"`
			Key  string `json:"key"`
		}
		if json.Unmarshal(input.Bytes(), &f) != nil || f.Type != "storage-key" {
			return nil, errors.New("expected a host storage key frame")
		}
		secret = f.Key
		clear(input.Bytes())
	} else {
		stored, err := keyring.Get(o.app, "storage-key")
		if err != nil {
			return nil, errors.New("storage key unavailable in OS keyring")
		}
		secret = stored
	}
	key, err := hex.DecodeString(secret)
	if err != nil || len(key) != 32 {
		return nil, errors.New("storage key must be 64 hex characters")
	}
	return key, nil
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout io.Writer) error {
	o, err := parseOptions(args)
	if err != nil {
		return err
	}
	diagnostics.Printf("start mode=%s", o.mode)
	cfg, err := loadConfig(o)
	if err != nil {
		return err
	}
	var dest recipient
	if o.phone != "" {
		var ok bool
		dest, ok = parseRecipient(o.phone)
		if !ok || dest.group {
			return errors.New("invalid pairing phone number")
		}
	}
	input := newScanner(stdin)
	key, err := getKey(ctx, o, input)
	if err != nil {
		return err
	}
	state, err := openState(ctx, o.data, key)
	clear(key)
	if err != nil {
		return err
	}
	defer state.close()
	if runtime.GOOS == "android" {
		androidResolver()
	}
	nameDevice(o.app)
	wa, err := newWhatsApp(ctx, state.db)
	if err != nil {
		return err
	}
	out := &publisher{}
	c, err := newCore(ctx, wa, state, cfg.Limits, out.send)
	if err != nil {
		return err
	}
	defer c.close()
	go c.periodic(c.ctx)
	switch o.mode {
	case "mesh":
		return runMesh(ctx, c, out, cfg)
	case "stdio":
		runStdio(ctx, c, out, input, stdout)
	case "unlink":
		res := c.handle(ctx, frame{T: "cmd", Action: "wa.unlink"})
		if res.Error != "" {
			return errors.New(res.Error)
		}
		fmt.Fprintln(stdout, "Unlinked. Send limits still apply.")
	case "link":
		var result waStatus
		out.set(func(f frame) {
			if f.Topic != "wa" {
				return
			}
			wasLinked := result.Linked
			result = f.Data.(waStatus)
			if wasLinked {
				return
			}
			if result.Error != "" {
				fmt.Fprintln(stdout, result.Error)
			}
			switch {
			case result.Linked:
				fmt.Fprintln(stdout, "WhatsApp linked.")
			case result.Code != "":
				fmt.Fprintln(stdout, "Enter this code in WhatsApp → Linked devices → Link with phone number:", result.Code)
			case result.QR != "":
				fmt.Fprintln(stdout, "Scan with WhatsApp → Linked devices → Link a device.")
				qrterminal.GenerateHalfBlock(result.QR, qrterminal.L, stdout)
			}
		})
		if err := c.statusError(false); err != nil {
			return errors.New("WhatsApp is stopped; run 'slope unlink' to clear it")
		}
		if c.statusError(true) == nil {
			fmt.Fprintln(stdout, "WhatsApp is already linked.")
			return nil
		}
		c.gate <- struct{}{}
		lctx, cancel := context.WithTimeout(c.ctx, 3*time.Minute)
		c.link(lctx, dest.id)
		cancel()
		out.set(nil)
		if !result.Linked {
			if result.Error != "" {
				return errors.New(result.Error)
			}
			return errors.New("WhatsApp linking did not complete")
		}
	}
	return nil
}

// Android has no conventional resolv.conf for the pure Go resolver.
func androidResolver() {
	if _, err := os.Stat("/etc/resolv.conf"); err == nil {
		return
	}
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var dialer net.Dialer
			var err error
			for _, server := range []string{"1.1.1.1:53", "8.8.8.8:53"} {
				var conn net.Conn
				conn, err = dialer.DialContext(ctx, network, server)
				if err == nil {
					return conn, nil
				}
			}
			return nil, err
		},
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		diagnostics.Printf("stop reason=%s", err)
		os.Exit(1)
	}
	if ctx.Err() != nil {
		diagnostics.Print("stop reason=shutdown")
	} else {
		diagnostics.Print("stop reason=completed")
	}
}
