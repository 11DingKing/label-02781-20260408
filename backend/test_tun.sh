#!/bin/bash

echo "=== P2P Punch Test Suite ==="
echo ""
echo "Platform: $(uname -s) $(uname -m)"
echo ""

# Detect platform
OS="$(uname -s)"

echo "--- Step 1: Build ---"
cargo build --release 2>&1
if [ $? -ne 0 ]; then
    echo "✗ Build failed!"
    exit 1
fi
echo "✓ Build succeeded"

echo ""
echo "--- Step 2: Binary check ---"
if [ -f "./target/release/p2p-punch" ]; then
    echo "✓ Binary found"
else
    echo "✗ Binary not found"
    exit 1
fi

echo ""
echo "--- Step 3: Help output ---"
./target/release/p2p-punch --help | grep -q "P2P NAT Hole Punching"
if [ $? -eq 0 ]; then
    echo "✓ Help output correct"
else
    echo "✗ Help output missing expected text"
fi

echo ""
echo "--- Step 4: Dependency check ---"
if [ "$OS" = "Linux" ]; then
    if ldd ./target/release/p2p-punch 2>/dev/null | grep -q "not found"; then
        echo "✗ Missing shared libraries"
        ldd ./target/release/p2p-punch | grep "not found"
    else
        echo "✓ All shared libraries satisfied (Linux)"
    fi
elif [ "$OS" = "Darwin" ]; then
    if otool -L ./target/release/p2p-punch 2>/dev/null | grep -q "not found"; then
        echo "✗ Missing dylibs"
    else
        echo "✓ All dylibs satisfied (macOS)"
    fi
else
    echo "⚠ Skipping dependency check on $OS"
fi

echo ""
echo "--- Step 5: Unit tests ---"
cargo test 2>&1
if [ $? -eq 0 ]; then
    echo "✓ All unit tests passed"
else
    echo "✗ Unit tests failed"
    exit 1
fi

echo ""
echo "--- Step 6: TUN device test (requires root) ---"
if [ "$EUID" -ne 0 ] 2>/dev/null; then
    echo "⚠ Skipping TUN test (not root). Run with sudo for full test."
else
    echo "Starting server in background..."
    ./target/release/p2p-punch server --port 19900 --no-tui &
    SERVER_PID=$!
    sleep 1

    if kill -0 $SERVER_PID 2>/dev/null; then
        echo "✓ Server started (PID $SERVER_PID)"
    else
        echo "✗ Server failed to start"
    fi

    # Clean up
    kill $SERVER_PID 2>/dev/null
    wait $SERVER_PID 2>/dev/null
    echo "✓ Server stopped"
fi

echo ""
echo "=== Manual Integration Test ==="
echo ""
echo "Terminal 1 (Server):"
echo "  sudo ./target/release/p2p-punch server --port 9900"
echo ""
echo "Terminal 2 (Client A):"
echo "  sudo ./target/release/p2p-punch client --server 127.0.0.1:9900 --nickname ClientA"
echo ""
echo "Terminal 3 (Client B):"
echo "  sudo ./target/release/p2p-punch client --server 127.0.0.1:9900 --nickname ClientB"
echo ""
echo "Expected:"
echo "- Both clients show [TUN:ON]"
echo "- Press P to punch → Mode: P2P or Relay"
echo "- ping <peer_vip> to verify connectivity"
echo ""
