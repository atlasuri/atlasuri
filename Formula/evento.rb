class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.10"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.10/evento-v0.4.10-aarch64-apple-darwin.tar.gz"
      sha256 "4d8d7c82a91bc1eeb742cd0079b9a01f4173cb4140275a194430072b12f5989e"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.10/evento-v0.4.10-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "0e82173814832393bc1073996473d2170dfe8e8f8585c8961977bb340c175a04"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.10", shell_output("#{bin}/evento --version")
  end
end
