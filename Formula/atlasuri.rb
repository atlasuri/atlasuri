class Atlasuri < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://atlasuri.dev"
  version "0.1.3"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/atlasuri/atlasuri/releases/download/v0.1.3/atlasuri-v0.1.3-aarch64-apple-darwin.tar.gz"
      sha256 "127b79423ce5817c9ecdea1f094becc1df7616d610af7e29e0df51c1fdaa624a"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/atlasuri/atlasuri/releases/download/v0.1.3/atlasuri-v0.1.3-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "ac781ab5838a7f0853162b9630540ffc30cfa76e0897ca95723965c44c9b2bb1"
    end
  end

  head do
    url "https://github.com/atlasuri/atlasuri.git", branch: "master"
    depends_on "cmake" => :build
    depends_on "node" => :build
    depends_on "pkgconf" => :build
    depends_on "rust" => :build
  end

  depends_on "openssl@3"

  def install
    if build.head?
      openssl = Formula["openssl@3"].opt_prefix.to_s
      ENV["OPENSSL_DIR"] = openssl
      ENV["OPENSSL_ROOT_DIR"] = openssl

      system "npm", "--prefix", "ui", "ci"
      system "npm", "--prefix", "ui", "run", "build"
      system "cargo", "build", "--locked", "--release", "--bins"
      bin.install "target/release/atlasuri", "target/release/atl", "target/release/atlasuri-client"
    else
      bin.install "atlasuri", "atl", "atlasuri-client"
    end
  end

  test do
    primary = shell_output("#{bin}/atlasuri --version")
    assert_match version.to_s, primary
    assert_equal primary, shell_output("#{bin}/atl --version")
  end
end
