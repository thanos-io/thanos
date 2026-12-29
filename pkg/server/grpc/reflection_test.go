// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package grpc

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/opentracing/opentracing-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	v1reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	v1alphareflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/thanos-io/thanos/pkg/api/query/querypb"
	"github.com/thanos-io/thanos/pkg/component"
	"github.com/thanos-io/thanos/pkg/exemplars/exemplarspb"
	"github.com/thanos-io/thanos/pkg/info/infopb"
	"github.com/thanos-io/thanos/pkg/metadata/metadatapb"
	"github.com/thanos-io/thanos/pkg/prober"
	"github.com/thanos-io/thanos/pkg/rules/rulespb"
	"github.com/thanos-io/thanos/pkg/status/statuspb"
	"github.com/thanos-io/thanos/pkg/store/storepb"
	"github.com/thanos-io/thanos/pkg/targets/targetspb"
)

func startReflectionTestServer(t *testing.T, logger log.Logger, opts ...Option) *grpc.ClientConn {
	t.Helper()

	if logger == nil {
		logger = log.NewNopLogger()
	}

	srv := New(
		logger,
		prometheus.NewRegistry(),
		opentracing.NoopTracer{},
		nil,
		nil,
		component.Query,
		prober.NewGRPC(),
		opts...,
	)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.srv.Serve(lis)
	}()

	t.Cleanup(func() {
		srv.srv.Stop()
		err := <-serveErr
		if err != nil && err != grpc.ErrServerStopped {
			t.Errorf("unexpected serve error: %v", err)
		}
	})

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
	})

	return conn
}

func registerAllThanosTestServices() []Option {
	return []Option{
		WithServer(func(s *grpc.Server) {
			rulespb.RegisterRulesServer(s, &rulespb.UnimplementedRulesServer{})
			storepb.RegisterStoreServer(s, &storepb.UnimplementedStoreServer{})
			storepb.RegisterWriteableStoreServer(s, &storepb.UnimplementedWriteableStoreServer{})
			infopb.RegisterInfoServer(s, &infopb.UnimplementedInfoServer{})
			querypb.RegisterQueryServer(s, &querypb.UnimplementedQueryServer{})
			targetspb.RegisterTargetsServer(s, &targetspb.UnimplementedTargetsServer{})
			metadatapb.RegisterMetadataServer(s, &metadatapb.UnimplementedMetadataServer{})
			exemplarspb.RegisterExemplarsServer(s, &exemplarspb.UnimplementedExemplarsServer{})
			statuspb.RegisterStatusServer(s, &statuspb.UnimplementedStatusServer{})
		}),
	}
}

func unmarshalAndValidateDescriptorSet(t *testing.T, rawFiles [][]byte) *descriptorpb.FileDescriptorSet {
	t.Helper()
	require.NotEmpty(t, rawFiles)

	fdSet := &descriptorpb.FileDescriptorSet{
		File: make([]*descriptorpb.FileDescriptorProto, 0, len(rawFiles)),
	}
	for _, b := range rawFiles {
		var fdp descriptorpb.FileDescriptorProto
		require.NoError(t, proto.Unmarshal(b, &fdp))
		fdSet.File = append(fdSet.File, &fdp)
	}
	return fdSet
}

func containsService(fdSet *descriptorpb.FileDescriptorSet, fullServiceName string) bool {
	for _, fdp := range fdSet.File {
		pkg := fdp.GetPackage()
		for _, svc := range fdp.GetService() {
			name := svc.GetName()
			if pkg != "" {
				name = pkg + "." + name
			}
			if name == fullServiceName {
				return true
			}
		}
	}
	return false
}

func TestReflectionV1(t *testing.T) {
	var logBuf strings.Builder
	logger := log.NewLogfmtLogger(&logBuf)

	conn := startReflectionTestServer(t, logger, registerAllThanosTestServices()...)
	require.Empty(t, logBuf.String(), "expected no warning logs when loading all Thanos service descriptors")

	client := v1reflectionpb.NewServerReflectionClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := client.ServerReflectionInfo(ctx)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, stream.CloseSend())
	}()

	// 1. ListServices
	require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
		MessageRequest: &v1reflectionpb.ServerReflectionRequest_ListServices{
			ListServices: "*",
		},
	}))
	resp, err := stream.Recv()
	require.NoError(t, err)
	listResp := resp.GetListServicesResponse()
	require.NotNil(t, listResp)

	var listed []string
	for _, s := range listResp.GetService() {
		listed = append(listed, s.GetName())
	}

	expectedServices := []string{
		"thanos.Rules",
		"thanos.Store",
		"thanos.WriteableStore",
		"thanos.info.Info",
		"thanos.Query",
		"thanos.Targets",
		"thanos.Metadata",
		"thanos.Exemplars",
		"thanos.Status",
		"grpc.health.v1.Health",
		"grpc.reflection.v1.ServerReflection",
		"grpc.reflection.v1alpha.ServerReflection",
	}
	for _, svc := range expectedServices {
		require.True(t, slices.Contains(listed, svc), "expected service %q in %v", svc, listed)
	}

	// 2. FileContainingSymbol for every service (fresh stream per service so all transitive dependencies are returned).
	servicesToDescribe := []string{
		"thanos.Rules",
		"thanos.Store",
		"thanos.WriteableStore",
		"thanos.info.Info",
		"thanos.Query",
		"thanos.Targets",
		"thanos.Metadata",
		"thanos.Exemplars",
		"thanos.Status",
		"grpc.health.v1.Health",
	}
	for _, svc := range servicesToDescribe {
		t.Run("v1/FileContainingSymbol/"+svc, func(t *testing.T) {
			s, err := client.ServerReflectionInfo(ctx)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, s.CloseSend())
			}()

			require.NoError(t, s.Send(&v1reflectionpb.ServerReflectionRequest{
				MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileContainingSymbol{
					FileContainingSymbol: svc,
				},
			}))
			r, err := s.Recv()
			require.NoError(t, err)
			require.Nil(t, r.GetErrorResponse(), "unexpected reflection error for %s: %v", svc, r.GetErrorResponse())

			fdResp := r.GetFileDescriptorResponse()
			require.NotNil(t, fdResp)

			fdSet := unmarshalAndValidateDescriptorSet(t, fdResp.GetFileDescriptorProto())
			require.True(t, containsService(fdSet, svc), "descriptor response did not contain service %s", svc)

			// Verify strict protodesc resolution succeeds (as grpcurl / buf clients require).
			files, err := protodesc.NewFiles(fdSet)
			require.NoError(t, err, "strict protodesc.NewFiles failed for %s", svc)
			desc, err := files.FindDescriptorByName(protoreflect.FullName(svc))
			require.NoError(t, err)
			require.Equal(t, protoreflect.FullName(svc), desc.FullName())
		})
	}

	// 3. FileContainingSymbol for methods and message/enum types (including conflicting package symbols).
	for _, sym := range []string{
		"thanos.Rules.Rules",
		"thanos.RulesRequest",
		"thanos.AlertState",
		"thanos.Targets.Targets",
		"thanos.TargetsRequest",
		"thanos.TargetHealth",
		"thanos.Store.Series",
		"thanos.SeriesRequest",
		"thanos.info.Info.Info",
	} {
		require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
			MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileContainingSymbol{
				FileContainingSymbol: sym,
			},
		}))
		r, err := stream.Recv()
		require.NoError(t, err)
		require.Nil(t, r.GetErrorResponse(), "unexpected error for symbol %s: %v", sym, r.GetErrorResponse())
		require.NotNil(t, r.GetFileDescriptorResponse())
		require.NotEmpty(t, r.GetFileDescriptorResponse().GetFileDescriptorProto())
	}

	// 4. FileByFilename for service files and transitive dependencies.
	for _, dep := range []string{
		"rules/rulespb/rpc.proto",
		"targets/targetspb/rpc.proto",
		"store/storepb/types.proto",
		"store/labelpb/types.proto",
		"store/storepb/prompb/types.proto",
		"gogoproto/gogo.proto",
	} {
		require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
			MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileByFilename{
				FileByFilename: dep,
			},
		}))
		r, err := stream.Recv()
		require.NoError(t, err)
		require.Nil(t, r.GetErrorResponse(), "unexpected error for file %s: %v", dep, r.GetErrorResponse())
		fdResp := r.GetFileDescriptorResponse()
		require.NotNil(t, fdResp)
		fdSet := unmarshalAndValidateDescriptorSet(t, fdResp.GetFileDescriptorProto())
		require.Equal(t, dep, fdSet.File[0].GetName())
	}

	// 5. AllExtensionNumbersOfType for known message and unknown symbol.
	require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
		MessageRequest: &v1reflectionpb.ServerReflectionRequest_AllExtensionNumbersOfType{
			AllExtensionNumbersOfType: "thanos.RulesRequest",
		},
	}))
	r, err := stream.Recv()
	require.NoError(t, err)
	require.Nil(t, r.GetErrorResponse())
	require.NotNil(t, r.GetAllExtensionNumbersResponse())
	require.Equal(t, "thanos.RulesRequest", r.GetAllExtensionNumbersResponse().GetBaseTypeName())

	require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
		MessageRequest: &v1reflectionpb.ServerReflectionRequest_AllExtensionNumbersOfType{
			AllExtensionNumbersOfType: "thanos.DoesNotExist",
		},
	}))
	r, err = stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, r.GetErrorResponse())
	require.Equal(t, int32(codes.NotFound), r.GetErrorResponse().GetErrorCode())

	// 6. Unknown symbol and unknown filename return NotFound.
	require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
		MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileContainingSymbol{
			FileContainingSymbol: "thanos.UnknownService",
		},
	}))
	r, err = stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, r.GetErrorResponse())
	require.Equal(t, int32(codes.NotFound), r.GetErrorResponse().GetErrorCode())

	require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
		MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileByFilename{
			FileByFilename: "nonexistent/file.proto",
		},
	}))
	r, err = stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, r.GetErrorResponse())
	require.Equal(t, int32(codes.NotFound), r.GetErrorResponse().GetErrorCode())
}

//nolint:staticcheck // SA1019: intentionally tests deprecated grpc_reflection_v1alpha backward compatibility.
func TestReflectionV1Alpha(t *testing.T) {
	conn := startReflectionTestServer(t, nil, registerAllThanosTestServices()...)
	client := v1alphareflectionpb.NewServerReflectionClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := client.ServerReflectionInfo(ctx)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, stream.CloseSend())
	}()

	// 1. ListServices
	require.NoError(t, stream.Send(&v1alphareflectionpb.ServerReflectionRequest{
		MessageRequest: &v1alphareflectionpb.ServerReflectionRequest_ListServices{
			ListServices: "*",
		},
	}))
	resp, err := stream.Recv()
	require.NoError(t, err)
	listResp := resp.GetListServicesResponse()
	require.NotNil(t, listResp)

	var listed []string
	for _, s := range listResp.GetService() {
		listed = append(listed, s.GetName())
	}
	for _, svc := range []string{"thanos.Rules", "thanos.Store", "thanos.info.Info", "grpc.health.v1.Health"} {
		require.True(t, slices.Contains(listed, svc), "expected service %q in %v", svc, listed)
	}

	// 2. FileContainingSymbol for Thanos services and grpc.health.v1.Health.
	for _, svc := range []string{"thanos.Rules", "thanos.Store", "thanos.info.Info", "grpc.health.v1.Health"} {
		t.Run("v1alpha/FileContainingSymbol/"+svc, func(t *testing.T) {
			s, err := client.ServerReflectionInfo(ctx)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, s.CloseSend())
			}()

			require.NoError(t, s.Send(&v1alphareflectionpb.ServerReflectionRequest{
				MessageRequest: &v1alphareflectionpb.ServerReflectionRequest_FileContainingSymbol{
					FileContainingSymbol: svc,
				},
			}))
			r, err := s.Recv()
			require.NoError(t, err)
			require.Nil(t, r.GetErrorResponse(), "unexpected reflection error for %s: %v", svc, r.GetErrorResponse())

			fdResp := r.GetFileDescriptorResponse()
			require.NotNil(t, fdResp)

			fdSet := unmarshalAndValidateDescriptorSet(t, fdResp.GetFileDescriptorProto())
			require.True(t, containsService(fdSet, svc))

			files, err := protodesc.NewFiles(fdSet)
			require.NoError(t, err, "strict protodesc.NewFiles failed for %s", svc)
			desc, err := files.FindDescriptorByName(protoreflect.FullName(svc))
			require.NoError(t, err)
			require.Equal(t, protoreflect.FullName(svc), desc.FullName())
		})
	}

	// 3. FileByFilename for transitive dependency.
	require.NoError(t, stream.Send(&v1alphareflectionpb.ServerReflectionRequest{
		MessageRequest: &v1alphareflectionpb.ServerReflectionRequest_FileByFilename{
			FileByFilename: "store/labelpb/types.proto",
		},
	}))
	r, err := stream.Recv()
	require.NoError(t, err)
	require.Nil(t, r.GetErrorResponse())
	fdSet := unmarshalAndValidateDescriptorSet(t, r.GetFileDescriptorResponse().GetFileDescriptorProto())
	require.Equal(t, "store/labelpb/types.proto", fdSet.File[0].GetName())

	// 4. Unknown symbol returns NotFound.
	require.NoError(t, stream.Send(&v1alphareflectionpb.ServerReflectionRequest{
		MessageRequest: &v1alphareflectionpb.ServerReflectionRequest_FileContainingSymbol{
			FileContainingSymbol: "thanos.UnknownService",
		},
	}))
	r, err = stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, r.GetErrorResponse())
	require.Equal(t, int32(codes.NotFound), r.GetErrorResponse().GetErrorCode())
}

func TestReflectionGracefulDegradation(t *testing.T) {
	var logBuf strings.Builder
	logger := log.NewLogfmtLogger(&logBuf)

	type dummyService interface{}
	missingProtoDesc := &grpc.ServiceDesc{
		ServiceName: "thanos.test.MissingProto",
		HandlerType: (*dummyService)(nil),
		Metadata:    "nonexistent/missing.proto",
	}
	nonStringMetadataDesc := &grpc.ServiceDesc{
		ServiceName: "thanos.test.NonStringMeta",
		HandlerType: (*dummyService)(nil),
		Metadata:    12345,
	}

	conn := startReflectionTestServer(
		t,
		logger,
		WithServer(func(s *grpc.Server) {
			s.RegisterService(missingProtoDesc, struct{}{})
			s.RegisterService(nonStringMetadataDesc, struct{}{})
			rulespb.RegisterRulesServer(s, &rulespb.UnimplementedRulesServer{})
		}),
	)

	client := v1reflectionpb.NewServerReflectionClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := client.ServerReflectionInfo(ctx)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, stream.CloseSend())
	}()

	// Valid gogo service and standard health service still resolve cleanly.
	for _, svc := range []string{"thanos.Rules", "grpc.health.v1.Health"} {
		require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
			MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileContainingSymbol{
				FileContainingSymbol: svc,
			},
		}))
		r, err := stream.Recv()
		require.NoError(t, err)
		require.Nil(t, r.GetErrorResponse(), "expected %s to resolve despite other service missing descriptor", svc)
		require.NotNil(t, r.GetFileDescriptorResponse())
	}

	// Missing service returns NotFound and logged a warning on startup.
	require.NoError(t, stream.Send(&v1reflectionpb.ServerReflectionRequest{
		MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileContainingSymbol{
			FileContainingSymbol: "thanos.test.MissingProto",
		},
	}))
	r, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, r.GetErrorResponse())
	require.Equal(t, int32(codes.NotFound), r.GetErrorResponse().GetErrorCode())

	require.Contains(t, logBuf.String(), "nonexistent/missing.proto")
}

func TestReflectionConcurrentLookups(t *testing.T) {
	conn := startReflectionTestServer(t, nil, registerAllThanosTestServices()...)
	client := v1reflectionpb.NewServerReflectionClient(conn)

	symbols := []string{
		"thanos.Rules",
		"thanos.Targets",
		"thanos.Store",
		"thanos.info.Info",
		"grpc.health.v1.Health",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for range 4 {
		for _, svc := range symbols {
			wg.Add(1)
			go func(sym string) {
				defer wg.Done()
				stream, err := client.ServerReflectionInfo(ctx)
				if err != nil {
					t.Errorf("ServerReflectionInfo(%s): %v", sym, err)
					return
				}
				defer func() {
					_ = stream.CloseSend()
				}()

				if err := stream.Send(&v1reflectionpb.ServerReflectionRequest{
					MessageRequest: &v1reflectionpb.ServerReflectionRequest_FileContainingSymbol{
						FileContainingSymbol: sym,
					},
				}); err != nil {
					t.Errorf("Send(%s): %v", sym, err)
					return
				}
				r, err := stream.Recv()
				if err != nil {
					t.Errorf("Recv(%s): %v", sym, err)
					return
				}
				if r.GetErrorResponse() != nil {
					t.Errorf("unexpected error for %s: %v", sym, r.GetErrorResponse())
					return
				}
				if len(r.GetFileDescriptorResponse().GetFileDescriptorProto()) == 0 {
					t.Errorf("empty file descriptor response for %s", sym)
				}
			}(svc)
		}
	}
	wg.Wait()
}

func TestDecodeGogoFileDescriptorInvalidGzip(t *testing.T) {
	_, err := decodeGogoFileDescriptor([]byte("not-gzip-data"))
	require.Error(t, err)
}
