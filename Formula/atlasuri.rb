class Atlasuri < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://atlasuri.dev"
  url "https://github.com/atlasuri/atlasuri.git", tag: "v0.1.0"
  version "0.1.0"
  head "https://github.com/atlasuri/atlasuri.git", branch: "master"
  license "Apache-2.0"

  depends_on "cmake" => :build
  depends_on "node" => :build
  depends_on "pkgconf" => :build
  depends_on "rust" => :build
  depends_on "openssl@3"

  def install
    openssl = Formula["openssl@3"].opt_prefix.to_s
    ENV["OPENSSL_DIR"] = openssl
    ENV["OPENSSL_ROOT_DIR"] = openssl

    system "npm", "--prefix", "ui", "ci"
    system "npm", "--prefix", "ui", "run", "build"
    system "cargo", "build", "--locked", "--release", "--bins"
    bin.install "target/release/atlasuri", "target/release/atl", "target/release/atlasuri-client"
  end

  test do
    primary = shell_output("#{bin}/atlasuri --version")
    assert_match version.to_s, primary
    assert_equal primary, shell_output("#{bin}/atl --version")
  end
end
