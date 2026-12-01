package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	groupferry "groupferry"
	"groupferry/control"
	"groupferry/forward"
	"groupferry/queries"
)

func main() {
	log.SetFlags(0)
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "serve":
		if err := serve(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	case "demo":
		if err := demo(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	case "decode":
		if err := decode(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: groupferry serve [options] | groupferry demo [-json] | groupferry decode <frame.bin>")
}

func serve(args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	controlAddress := flags.String("control", "127.0.0.1:7351", "loopback control UDP address")
	dataAddress := flags.String("data", "127.0.0.1:7352", "loopback data UDP address")
	receivers := flags.String("receivers", "", "comma-separated receiver=loopback-host:port mappings")
	if err := flags.Parse(args); err != nil {
		return err
	}
	sink := forward.NewUDPSink()
	if *receivers != "" {
		for _, mapping := range strings.Split(*receivers, ",") {
			parts := strings.SplitN(mapping, "=", 2)
			if len(parts) != 2 {
				return fmt.Errorf("invalid receiver mapping %q", mapping)
			}
			if err := sink.Register(parts[0], parts[1]); err != nil {
				return fmt.Errorf("receiver %q: %w", parts[0], err)
			}
		}
	}
	service, err := groupferry.New(groupferry.ServiceConfig{Sink: sink, Query: queries.DefaultConfig()})
	if err != nil {
		return err
	}
	server, err := groupferry.NewServer(service, groupferry.ServerConfig{ControlAddress: *controlAddress, DataAddress: *dataAddress, ReadBuffer: 65535})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := server.Listen(ctx); err != nil {
		return err
	}
	controlBound, dataBound := server.Addresses()
	log.Printf("GroupFerry control=%s data=%s", controlBound, dataBound)
	<-ctx.Done()
	return server.Close()
}

func demo(args []string) error {
	flags := flag.NewFlagSet("demo", flag.ContinueOnError)
	asJSON := flags.Bool("json", false, "emit JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	now := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	service, err := groupferry.New(groupferry.ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink})
	if err != nil {
		return err
	}
	group := netip.MustParseAddr("239.35.0.1")
	sourceA := netip.MustParseAddr("192.0.2.10")
	sourceB := netip.MustParseAddr("192.0.2.11")
	for index, receiver := range []string{"alpha", "beta"} {
		sources := []netip.Addr{sourceA}
		if index == 1 {
			sources = []netip.Addr{sourceB}
		}
		_, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: receiver, Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: sources, Lease: time.Minute}}})
		if err != nil {
			return err
		}
	}
	plan, err := service.PublishPlan("lab0", group, sourceA)
	if err != nil {
		return err
	}
	result, report, err := service.Send(forward.Datagram{ID: "demo-1", Interface: "lab0", Group: group, Source: sourceA, Payload: []byte("hello group"), ReceivedAt: now})
	if err != nil {
		return err
	}
	output := map[string]any{"plan": plan, "result": result, "report": report, "alpha_packets": len(sink.Messages("alpha")), "beta_packets": len(sink.Messages("beta"))}
	if *asJSON {
		encoded, _ := json.MarshalIndent(output, "", "  ")
		fmt.Println(string(encoded))
	} else {
		fmt.Printf("plan=%d recipients=%d alpha=%d beta=%d gaps=%d\n", plan.Generation, len(plan.Recipients), len(sink.Messages("alpha")), len(sink.Messages("beta")), len(report.Gaps))
	}
	return nil
}

func decode(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("decode requires one frame path")
	}
	data, err := os.ReadFile(args[0])
	if err != nil {
		return err
	}
	message, err := control.Decode(data)
	if err != nil {
		return err
	}
	encoded, _ := json.MarshalIndent(message, "", "  ")
	fmt.Println(string(encoded))
	return nil
}
