// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package grpc

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	gogoproto "github.com/gogo/protobuf/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
	v1reflectiongrpc "google.golang.org/grpc/reflection/grpc_reflection_v1"
	v1alphareflectiongrpc "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

type multiResolver struct {
	resolvers  []protodesc.Resolver
	localFiles []*protoregistry.Files
}

func newMultiResolver() *multiResolver {
	return &multiResolver{
		resolvers: []protodesc.Resolver{protoregistry.GlobalFiles},
	}
}

func (r *multiResolver) FindFileByPath(path string) (protoreflect.FileDescriptor, error) {
	for _, res := range r.resolvers {
		fd, err := res.FindFileByPath(path)
		if err == nil || !errors.Is(err, protoregistry.NotFound) {
			return fd, err
		}
	}
	return nil, protoregistry.NotFound
}

func (r *multiResolver) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	for _, res := range r.resolvers {
		desc, err := res.FindDescriptorByName(name)
		if err == nil || !errors.Is(err, protoregistry.NotFound) {
			return desc, err
		}
	}
	return nil, protoregistry.NotFound
}

// registerFile registers fd in the first local registry that accepts it without
// a namespace conflict. Independent Thanos proto files in the same package can
// share top-level enum value names (e.g., thanos.UNKNOWN in rules/rulespb/rpc.proto
// and targets/targetspb/rpc.proto), so placing conflicting files in separate
// registries lets reflection resolve all services cleanly.
func (r *multiResolver) registerFile(fd protoreflect.FileDescriptor) error {
	if _, err := r.FindFileByPath(fd.Path()); err == nil {
		return nil
	}
	for _, files := range r.localFiles {
		if err := files.RegisterFile(fd); err == nil {
			return nil
		}
	}
	files := new(protoregistry.Files)
	if err := files.RegisterFile(fd); err != nil {
		return err
	}
	r.localFiles = append(r.localFiles, files)
	r.resolvers = append(r.resolvers, files)
	return nil
}

// registerReflection registers both v1 and v1alpha gRPC server reflection
// services using a descriptor resolver that includes gogo/protobuf file
// descriptors in addition to protoregistry.GlobalFiles.
func registerReflection(s *grpc.Server, logger log.Logger) {
	resolver := newReflectionResolver(s, logger)
	opts := reflection.ServerOptions{
		Services:           s,
		DescriptorResolver: resolver,
	}
	v1alphareflectiongrpc.RegisterServerReflectionServer(s, reflection.NewServer(opts))
	v1reflectiongrpc.RegisterServerReflectionServer(s, reflection.NewServerV1(opts))
}

func newReflectionResolver(s *grpc.Server, logger log.Logger) protodesc.Resolver {
	resolver := newMultiResolver()

	serviceInfo := s.GetServiceInfo()
	serviceNames := make([]string, 0, len(serviceInfo))
	for name := range serviceInfo {
		serviceNames = append(serviceNames, name)
	}
	sort.Strings(serviceNames)

	visiting := make(map[string]bool)
	for _, svcName := range serviceNames {
		filePath, ok := serviceInfo[svcName].Metadata.(string)
		if !ok || filePath == "" {
			continue
		}
		if err := loadGogoFileDescriptor(filePath, resolver, visiting, logger); err != nil {
			level.Warn(logger).Log(
				"msg", "failed to load protobuf file descriptor for gRPC reflection",
				"service", svcName,
				"file", filePath,
				"err", err,
			)
		}
	}

	return resolver
}

func loadGogoFileDescriptor(
	filePath string,
	resolver *multiResolver,
	visiting map[string]bool,
	logger log.Logger,
) error {
	if _, err := resolver.FindFileByPath(filePath); err == nil {
		return nil
	}
	if visiting[filePath] {
		return fmt.Errorf("cyclic protobuf file descriptor dependency on %q", filePath)
	}
	visiting[filePath] = true
	defer delete(visiting, filePath)

	raw := lookupGogoFileDescriptor(filePath)
	if len(raw) == 0 {
		return fmt.Errorf("file descriptor %q not found in protoregistry.GlobalFiles or gogo/protobuf registry", filePath)
	}

	fdp, err := decodeGogoFileDescriptor(raw)
	if err != nil {
		return fmt.Errorf("decode gogo file descriptor %q: %w", filePath, err)
	}
	if fdp.GetName() != filePath {
		fdp.Name = proto.String(filePath)
	}

	var depErr error
	for _, dep := range fdp.GetDependency() {
		if err := loadGogoFileDescriptor(dep, resolver, visiting, logger); err != nil {
			level.Warn(logger).Log(
				"msg", "failed to load transitive protobuf dependency for gRPC reflection",
				"file", filePath,
				"dependency", dep,
				"err", err,
			)
			depErr = err
		}
	}

	var fd protoreflect.FileDescriptor
	if depErr == nil {
		fd, err = protodesc.NewFile(fdp, resolver)
	} else {
		fd, err = protodesc.FileOptions{AllowUnresolvable: true}.New(fdp, resolver)
	}
	if err != nil {
		return fmt.Errorf("build file descriptor %q: %w", filePath, err)
	}

	if err := resolver.registerFile(fd); err != nil {
		return fmt.Errorf("register file descriptor %q: %w", filePath, err)
	}
	return nil
}

func lookupGogoFileDescriptor(filePath string) []byte {
	if raw := gogoproto.FileDescriptor(filePath); len(raw) > 0 {
		return raw
	}
	// github.com/gogo/protobuf/gogoproto registers its descriptor under "gogo.proto",
	// whereas Thanos proto files import it as "gogoproto/gogo.proto".
	if filePath == "gogoproto/gogo.proto" {
		return gogoproto.FileDescriptor("gogo.proto")
	}
	return nil
}

func decodeGogoFileDescriptor(raw []byte) (*descriptorpb.FileDescriptorProto, error) {
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("create gzip reader: %w", err)
	}
	uncompressed, readErr := io.ReadAll(gz)
	closeErr := gz.Close()
	if readErr != nil {
		return nil, fmt.Errorf("decompress descriptor: %w", readErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close gzip reader: %w", closeErr)
	}

	var fdp descriptorpb.FileDescriptorProto
	if err := proto.Unmarshal(uncompressed, &fdp); err != nil {
		return nil, fmt.Errorf("unmarshal FileDescriptorProto: %w", err)
	}
	return &fdp, nil
}
