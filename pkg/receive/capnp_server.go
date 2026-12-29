// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package receive

import (
	"context"
	"net"
	"sync"

	"capnproto.org/go/capnp/v3"
	"capnproto.org/go/capnp/v3/rpc"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/thanos-io/thanos/pkg/receive/writecapnp"
)

type CapNProtoServer struct {
	listener net.Listener
	server   writecapnp.Writer
	logger   log.Logger

	mu     sync.Mutex
	closed bool
}

func NewCapNProtoServer(listener net.Listener, handler *CapNProtoHandler, logger log.Logger) *CapNProtoServer {
	return &CapNProtoServer{
		listener: listener,
		server:   writecapnp.Writer_ServerToClient(handler),
		logger:   logger,
	}
}

func (c *CapNProtoServer) ListenAndServe() error {
	for {
		conn, err := c.listener.Accept()
		if err != nil {
			return err
		}

		// Take the reference before waiting for the preface: Shutdown may release
		// the server meanwhile, and AddRef on a released client panics.
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			_ = conn.Close()
			continue
		}
		bootstrap := capnp.Client(c.server).AddRef()
		c.mu.Unlock()

		go func() {
			transport, err := writecapnp.NewServerTransport(conn)
			if err != nil {
				level.Debug(c.logger).Log("msg", "failed to set up capnproto transport", "peer", conn.RemoteAddr(), "err", err)
				bootstrap.Release()
				_ = conn.Close()
				return
			}
			rpcConn := rpc.NewConn(transport, &rpc.Options{
				// The BootstrapClient is the RPC interface that will be made available
				// to the remote endpoint by default.
				BootstrapClient: bootstrap,
			})
			<-rpcConn.Done()
		}()
	}
}

func (c *CapNProtoServer) Shutdown() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.server.Release()
}

type CapNProtoHandler struct {
	writer  *CapNProtoWriter
	limiter *Limiter
	logger  log.Logger
}

func NewCapNProtoHandler(reg prometheus.Registerer, logger log.Logger, writer *CapNProtoWriter, limiter *Limiter) *CapNProtoHandler {
	return &CapNProtoHandler{
		logger:  logger,
		writer:  writer,
		limiter: limiter,
	}
}

func (c CapNProtoHandler) Write(ctx context.Context, call writecapnp.Writer_write) error {
	call.Go()

	writeGate := c.limiter.ReplicationWriteGate()
	if err := writeGate.Start(ctx); err != nil {
		level.Debug(c.logger).Log("msg", "write gate wait aborted", "err", err)
		result, allocErr := call.AllocResults()
		if allocErr != nil {
			return allocErr
		}
		result.SetError(writecapnp.WriteError_unavailable)
		return nil
	}
	defer writeGate.Done()

	wr, err := call.Args().Wr()
	if err != nil {
		return err
	}

	var errs tenantErrors
	write := func(tenant string, req *writecapnp.Request) {
		var tenantErrs writeErrors
		tenantErrs.Add(c.writer.Write(ctx, req))
		tenantErrs.Add(req.Close())
		errs.Add(errors.Wrapf(tenantErrs.ErrOrNil(), "writing data of tenant %q to local TSDB", tenant))
	}

	if wr.HasTimeSeries() {
		t, err := wr.Tenant()
		if err != nil {
			return err
		}

		req, err := writecapnp.NewSingleTenantRequest(wr, t)
		if err != nil {
			return err
		}

		write(t, req)
	} else {
		data, err := wr.Data()
		if err != nil {
			return err
		}

		symTable, err := wr.Symbols()
		if err != nil {
			return err
		}

		for i := 0; i < data.Len(); i++ {
			d := data.At(i)

			tenant, err := d.Tenant()
			if err != nil {
				return err
			}

			req, err := writecapnp.NewRequest(d, symTable, tenant)
			if err != nil {
				return err
			}

			write(tenant, req)
		}
	}

	if err := errs.ErrOrNil(); err != nil {
		level.Debug(c.logger).Log("msg", "failed to handle request", "err", err)
		result, allocErr := call.AllocResults()
		if allocErr != nil {
			return allocErr
		}

		switch errors.Cause(err) {
		case nil:
			return nil
		case errNotReady:
			result.SetError(writecapnp.WriteError_unavailable)
		case errUnavailable:
			result.SetError(writecapnp.WriteError_unavailable)
		case errConflict:
			result.SetError(writecapnp.WriteError_alreadyExists)
		case errBadReplica:
			result.SetError(writecapnp.WriteError_invalidArgument)
		default:
			result.SetError(writecapnp.WriteError_internal)
			if cerr := result.SetExtraErrorContext(err.Error()); cerr != nil {
				level.Error(c.logger).Log("msg", "failed to set extra error context", "err", cerr)
			}
		}
	}

	return nil
}
