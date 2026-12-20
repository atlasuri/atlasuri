class Evento < Formula
  desc "AI-first multi-protocol integration, chaos, and load testing platform"
  homepage "https://github.com/gratluri/evento"
  version "0.4.9"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/gratluri/evento/releases/download/v0.4.9/evento-v0.4.9-aarch64-apple-darwin.tar.gz"
      sha256 "e552b9c8ad8373e2ddd41a9b87009008a9f9438babdb28d44bd236fbb3d787e2"
    end
  end

  on_linux do
    on_intel do
      url "https://github.com/gratluri/evento/releases/download/v0.4.9/evento-v0.4.9-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "7f980200ea354a0159bb13719d028b8e5bd45470ec01106278d5ce3f0798d7cf"
    end
  end

  def install
    bin.install "evento", "evento-client"
  end

  test do
    assert_match "0.4.9", shell_output("#{bin}/evento --version")
  end
end
