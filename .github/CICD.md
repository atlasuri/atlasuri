# CI/CD Pipeline

## Overview

The project uses GitHub Actions for continuous integration and continuous deployment.

## Workflows

### 1. CI (ci.yml)

Runs on every push to master/main and pull requests.

**Steps:**
1. Checkout code
2. Set up Node.js 22
3. Install dependencies and build Admin UI
4. Typecheck, test, and build Admin UI
5. Set up Rust toolchain with rustfmt and clippy
6. Check code formatting
7. Run Clippy for linting
8. Run all tests

### 2. Docker Build (ci.yml)

Runs on every push to master/main.

**Steps:**
1. Checkout code
2. Build Docker image tagged as evento:ci

### 3. Release (release.yml)

Runs on every git tag matching v*.

**Steps:**
1. Checkout code
2. Set up Node.js 22
3. Build Admin UI
4. Set up Rust toolchain with cross-compilation targets
5. Build binaries for:
   - macOS (aarch64-apple-darwin)
   - Linux (x86_64-unknown-linux-gnu)
6. Package binaries into tar.gz archives
7. Calculate SHA256 checksums
8. Upload to GitHub release

### 4. Homebrew Formula Update (homebrew.yml)

Runs on every git tag matching v*.

**Steps:**
1. Checkout code
2. Update Homebrew formula with new version
3. Commit and push formula to Homebrew tap