package main

import (
	"log"
	"sync"

	"github.com/bluenviron/gortsplib/v4"
	"github.com/bluenviron/gortsplib/v4/pkg/base"
	"github.com/bluenviron/gortsplib/v4/pkg/description"
	"github.com/bluenviron/gortsplib/v4/pkg/format"
	"github.com/pion/rtp"
)

// This example shows how to
// 1. create a RTSP server which accepts plain connections
// 2. allow a single client to publish a stream with TCP or UDP
// 3. allow multiple clients to read that stream with TCP, UDP or UDP-multicast

type serverHandler struct {
	s          *gortsplib.Server
	mutex      sync.RWMutex
	streams    map[string]*gortsplib.ServerStream
	publishers map[*gortsplib.ServerSession]*gortsplib.ServerStream
}

// called when a connection is opened.
func (sh *serverHandler) OnConnOpen(ctx *gortsplib.ServerHandlerOnConnOpenCtx) {
	log.Printf("conn opened")
}

// called when a connection is closed.
func (sh *serverHandler) OnConnClose(ctx *gortsplib.ServerHandlerOnConnCloseCtx) {
	log.Printf("conn closed (%v)", ctx.Error)
}

// called when a session is opened.
func (sh *serverHandler) OnSessionOpen(ctx *gortsplib.ServerHandlerOnSessionOpenCtx) {
	log.Printf("session opened")
}

// called when a session is closed.
func (sh *serverHandler) OnSessionClose(ctx *gortsplib.ServerHandlerOnSessionCloseCtx) {
	log.Printf("session closed")

	sh.mutex.Lock()
	defer sh.mutex.Unlock()

	if stream, ok := sh.publishers[ctx.Session]; ok {
		log.Printf("Publisher for path '%s' disconnected, closing stream.", ctx.Session.SetuppedPath())
		delete(sh.streams, ctx.Session.SetuppedPath())
		delete(sh.publishers, ctx.Session)
		stream.Close()
	}
}

// called when receiving a DESCRIBE request.
func (sh *serverHandler) OnDescribe(ctx *gortsplib.ServerHandlerOnDescribeCtx) (*base.Response, *gortsplib.ServerStream, error) {
	log.Printf("DESCRIBE request for path '%s'", ctx.Path)

	sh.mutex.RLock()
	defer sh.mutex.RUnlock()

	if stream, ok := sh.streams[ctx.Path]; ok {
		return &base.Response{StatusCode: base.StatusOK}, stream, nil
	}

	log.Printf("Stream for path '%s' not found", ctx.Path)
	return &base.Response{StatusCode: base.StatusNotFound}, nil, nil
}

// called when receiving an ANNOUNCE request.
func (sh *serverHandler) OnAnnounce(ctx *gortsplib.ServerHandlerOnAnnounceCtx) (*base.Response, error) {
	log.Printf("ANNOUNCE request for path '%s'", ctx.Path)

	sh.mutex.Lock()
	defer sh.mutex.Unlock()

	if _, ok := sh.streams[ctx.Path]; ok {
		return &base.Response{StatusCode: base.StatusNotFound}, nil
	}

	log.Printf("Medias: %v", ctx.Description.Medias)
	stream := gortsplib.NewServerStream(sh.s, ctx.Description)
	sh.streams[ctx.Path] = stream

	sh.publishers[ctx.Session] = stream

	return &base.Response{StatusCode: base.StatusOK}, nil
}

// called when receiving a SETUP request.
func (sh *serverHandler) OnSetup(ctx *gortsplib.ServerHandlerOnSetupCtx) (*base.Response, *gortsplib.ServerStream, error) {
	log.Printf("SETUP request for path '%s'", ctx.Path)

	sh.mutex.RLock()
	defer sh.mutex.RUnlock()

	if stream, ok := sh.streams[ctx.Path]; ok {
		return &base.Response{StatusCode: base.StatusOK}, stream, nil
	}
	return &base.Response{StatusCode: base.StatusNotFound}, nil, nil
}

// called when receiving a PLAY request.
func (sh *serverHandler) OnPlay(ctx *gortsplib.ServerHandlerOnPlayCtx) (*base.Response, error) {
	log.Printf("play request")

	return &base.Response{
		StatusCode: base.StatusOK,
	}, nil
}

// called when receiving a RECORD request.
func (sh *serverHandler) OnRecord(ctx *gortsplib.ServerHandlerOnRecordCtx) (*base.Response, error) {
	log.Printf("RECORD request for path '%s'", ctx.Path)
	sh.mutex.RLock()
	stream, ok := sh.streams[ctx.Path]
	sh.mutex.RUnlock()

	if !ok {
		log.Printf("Stream for path '%s' not found for RECORD", ctx.Path)
		return &base.Response{StatusCode: base.StatusNotFound}, nil
	}

	// called when receiving a RTP packet
	ctx.Session.OnPacketRTPAny(func(medi *description.Media, forma format.Format, pkt *rtp.Packet) {
		// route the RTP packet to all readers
		stream.WritePacketRTP(medi, pkt)
	})

	log.Printf("Finished recording for path '%s'", ctx.Path)
	return &base.Response{StatusCode: base.StatusOK}, nil
}

func main() {
	// configure the server
	h := &serverHandler{}
	h.streams = make(map[string]*gortsplib.ServerStream)
	h.publishers = make(map[*gortsplib.ServerSession]*gortsplib.ServerStream)
	h.s = &gortsplib.Server{
		Handler:     h,
		RTSPAddress: ":8555",
		// UDPRTPAddress:     ":18000",
		// UDPRTCPAddress:    ":18001",
		// MulticastIPRange:  "224.1.0.0/16",
		// MulticastRTPPort:  8002,
		// MulticastRTCPPort: 8003,
	}

	// start server and wait until a fatal error
	log.Printf("server is ready")
	panic(h.s.StartAndWait())
}
