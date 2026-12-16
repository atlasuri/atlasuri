class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.7"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.7/evento-v0.4.7-aarch64-apple-darwin.tar.gz"
      sha256 "3dde988f223ea53d3e9c5050f0b08ca07bc685584b8e5eeb6b5ac20742b0316b"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.7/evento-v0.4.7-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "341827d2e2f495f84a07f6f68523a8c667073590a8ec80d1b2ccc5302350c48c"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.7", shell_output("#{bin}/evento --version")
  end
end
