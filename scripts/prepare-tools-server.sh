#!/bin/bash
#
# Script to prepare tools for HTTP server
# Run this script to build/download all required tools and prepare them for upload
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Tool versions (keep in sync with Makefile)
BUF_VERSION="${BUF_VERSION:-v1.47.2}"
PROTOC_GEN_GO_VERSION="${PROTOC_GEN_GO_VERSION:-v1.36.6}"
PROTOC_GEN_GO_GRPC_VERSION="${PROTOC_GEN_GO_GRPC_VERSION:-v1.5.1}"
RCLONE_VERSION="${RCLONE_VERSION:-1.74.4}"
PLATFORM="${PLATFORM:-linux/amd64}"

OUTPUT_DIR="${1:-./tools-server-files}"

# Convert to absolute path
OUTPUT_DIR="$(cd "$(dirname "$OUTPUT_DIR")" 2>/dev/null && pwd)/$(basename "$OUTPUT_DIR")" || OUTPUT_DIR="$PROJECT_ROOT/$(basename "$OUTPUT_DIR")"

echo "=========================================="
echo "Preparing tools for HTTP server"
echo "=========================================="
echo "Output directory: $OUTPUT_DIR"
echo "Platform: $PLATFORM"
echo ""

mkdir -p "$OUTPUT_DIR"

# Extract platform components
IFS='/' read -r GOOS GOARCH <<< "$PLATFORM"
export GOOS GOARCH

echo "1/4 Building buf@${BUF_VERSION}..."
GOBIN="$OUTPUT_DIR" go install "github.com/bufbuild/buf/cmd/buf@${BUF_VERSION}"
mv "$OUTPUT_DIR/buf" "$OUTPUT_DIR/buf-${BUF_VERSION}-${GOOS}-${GOARCH}"

echo "2/4 Building protoc-gen-go@${PROTOC_GEN_GO_VERSION}..."
GOBIN="$OUTPUT_DIR" go install "google.golang.org/protobuf/cmd/protoc-gen-go@${PROTOC_GEN_GO_VERSION}"
mv "$OUTPUT_DIR/protoc-gen-go" "$OUTPUT_DIR/protoc-gen-go-${PROTOC_GEN_GO_VERSION}-${GOOS}-${GOARCH}"

echo "3/4 Building protoc-gen-go-grpc@${PROTOC_GEN_GO_GRPC_VERSION}..."
GOBIN="$OUTPUT_DIR" go install "google.golang.org/grpc/cmd/protoc-gen-go-grpc@${PROTOC_GEN_GO_GRPC_VERSION}"
mv "$OUTPUT_DIR/protoc-gen-go-grpc" "$OUTPUT_DIR/protoc-gen-go-grpc-${PROTOC_GEN_GO_GRPC_VERSION}-${GOOS}-${GOARCH}"

echo "4/4 Downloading rclone@${RCLONE_VERSION}..."
TEMP_DIR=$(mktemp -d)
trap "rm -rf $TEMP_DIR" EXIT

RCLONE_ARCHIVE="rclone-v${RCLONE_VERSION}-${GOOS}-${GOARCH}.zip"
curl -fsSL "https://downloads.rclone.org/v${RCLONE_VERSION}/${RCLONE_ARCHIVE}" -o "$TEMP_DIR/${RCLONE_ARCHIVE}"
unzip -q "$TEMP_DIR/${RCLONE_ARCHIVE}" -d "$TEMP_DIR"
mv "$TEMP_DIR/rclone-v${RCLONE_VERSION}-${GOOS}-${GOARCH}/rclone" "$OUTPUT_DIR/rclone-${RCLONE_VERSION}-${GOOS}-${GOARCH}"

echo ""
echo "=========================================="
echo "✅ All tools prepared successfully!"
echo "=========================================="
echo ""
echo "Files in $OUTPUT_DIR:"
ls -lh "$OUTPUT_DIR"
echo ""
echo "Next steps:"
echo "  1. Upload these files to your HTTP server under /tools/"
echo "  2. Set TOOLS_HTTP_SERVER in Makefile or environment:"
echo "     export TOOLS_HTTP_SERVER=http://your-server.example.com/tools"
echo "  3. Run 'make tools' to test downloading from your server"
echo ""
