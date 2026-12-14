class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.6"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.6/evento-v0.4.6-aarch64-apple-darwin.tar.gz"
      sha256 "4f8ca3d2746c4552e65b75eadd3b4e7e096fb487a2ce3f21124fb02c87dad5c3"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.6/evento-v0.4.6-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "82da33e8d242c5b67ede38a802921f2fe64532da17634fcc5205d4d6cea6c4e6"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.6", shell_output("#{bin}/evento --version")
  end
end
