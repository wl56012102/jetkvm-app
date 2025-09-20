package kvm

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gwatts/rootcerts"
)

var appCtx context.Context

func Main() {
	LoadConfig()
	logger.Debug().Msg("config loaded")

	var cancel context.CancelFunc
	appCtx, cancel = context.WithCancel(context.Background())
	defer cancel()
	logger.Info().Msg("starting JetKvm")

	http.DefaultClient.Timeout = 1 * time.Minute

	err := rootcerts.UpdateDefaultTransport()
	if err != nil {
		logger.Warn().Err(err).Msg("failed to load CA certs")
	}

	initNetwork()

	StartNativeCtrlSocketServer()
	StartNativeVideoSocketServer()

	go func() {
		err = ExtractAndRunNativeBin()
		if err != nil {
			logger.Warn().Err(err).Msg("failed to extract and run native bin")
			//TODO: prepare an error message screen buffer to show on kvm screen
		}
	}()

	initUsbGadget()

	go RunWebServer()

	// As websocket client already checks if the cloud token is set, we can start it here.
	go RunWebsocketClient()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	<-sigs
	logger.Info().Msg("JetKVM Shutting Down")

}
