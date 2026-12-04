# frozen_string_literal: true

module OMQ
  module Backend
    module Rust
      VERSION = "0.3.4"
    end
  end

  module Rust
    OMQ_JAVA_VERSION = "0.6.5"
    OMQ_JAVA_CLASSIFIERS = [
      "linux-aarch64",
      "linux-x86_64",
      "macos-aarch64",
      "macos-x86_64",
      "windows-x86_64",
    ].freeze
  end
end
