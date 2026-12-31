class Atlasuri < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://atlasuri.dev"
  version "0.1.4"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/atlasuri/atlasuri/releases/download/v0.1.4/atlasuri-v0.1.4-aarch64-apple-darwin.tar.gz"
      sha256 "df257a2d518a3b4e872f38f18b70dfad66419807318f95d49143c56cd3ebcddd"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/atlasuri/atlasuri/releases/download/v0.1.4/atlasuri-v0.1.4-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "dc67517eaec11e900219bf9a446db6805bd56f36a07c35a844cfbf4de6a86292"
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
