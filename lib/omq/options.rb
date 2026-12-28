# frozen_string_literal: true

module OMQ
  # Pure Ruby socket options.
  #
  # All timeouts are in seconds (Numeric) or nil (no timeout).
  # HWM values are integers. Setters raise +ArgumentError+ for values
  # out of range, and take libzmq's -1 where libzmq means "no limit" by
  # it: forever for +linger+ and the timeouts, unlimited for
  # +max_message_size+, the OS default for +sndbuf+ and +rcvbuf+, and
  # +heartbeat_interval+ for +heartbeat_timeout+. A +heartbeat_interval+
  # or +heartbeat_ttl+ of 0 turns it off, as in libzmq.
  #
  class Options
    DEFAULT_HWM = 1000


    # Longest identity ZMTP's READY command carries.
    MAX_IDENTITY_SIZE = 255


    MUTE_STRATEGIES = %i[block drop_newest drop_oldest].freeze


    # @param linger [Numeric] linger period in seconds on close
    #   (default Float::INFINITY = wait forever, matching libzmq).
    #   Pass 0 for immediate drop-on-close.
    #
    def initialize(linger: Float::INFINITY)
      @send_hwm              = DEFAULT_HWM
      @recv_hwm              = DEFAULT_HWM
      @linger                = linger
      @identity              = "".b
      @router_mandatory      = false
      @read_timeout          = nil   # seconds, nil = no timeout
      @write_timeout         = nil
      @reconnect_interval    = 0.1   # seconds; Range sets backoff min..max
      @heartbeat_interval    = nil   # seconds, nil = disabled
      @heartbeat_ttl         = nil   # seconds, nil = advertise no TTL
      @heartbeat_timeout     = nil   # seconds, nil = use heartbeat_interval
      @max_message_size      = nil      # bytes, nil = unlimited
      @max_message_parts     = 1024     # frames per received message, nil = unlimited
      @max_peer_subscriptions = 65_536  # prefixes/groups one peer may hold, nil = unlimited
      @conflate              = false
      @xpub_verbose          = false
      @xpub_verboser         = false
      @sndbuf                = nil   # bytes, nil = OS default
      @rcvbuf                = nil   # bytes, nil = OS default
      @tcp_keepalive          = nil  # nil = OS default, true/false
      @tcp_keepalive_idle     = nil  # seconds, nil = OS default
      @tcp_keepalive_interval = nil  # seconds, nil = OS default
      @tcp_keepalive_count    = nil  # probes, nil = OS default
      @on_mute               = :block   # :block, :drop_newest, :drop_oldest
      @mechanism             = Protocol::ZMTP::Mechanism::Null.new
    end


    # @!attribute send_hwm
    #   @return [Integer] send high water mark (default 1000, 0 = unbounded)
    # @!attribute recv_hwm
    #   @return [Integer] receive high water mark (default 1000, 0 = unbounded)
    # @!attribute linger
    #   @return [Numeric] linger period in seconds on close
    #     (Float::INFINITY = wait forever, 0 = immediate drop)
    # @!attribute identity
    #   @return [String] socket identity for ROUTER addressing (default "")
    # @!attribute router_mandatory
    #   @return [Boolean] raise on unroutable messages (default false)
    # @!attribute conflate
    #   @return [Boolean] keep only the latest message for each
    #     subscriber, per group on a RADIO (default false)
    # @!attribute xpub_verbose
    #   @return [Boolean] XPUB reports every subscribe, not only a topic's
    #     first (default false, libzmq's ZMQ_XPUB_VERBOSE)
    # @!attribute xpub_verboser
    #   @return [Boolean] XPUB also reports every cancel, not only a
    #     topic's last (default false, libzmq's ZMQ_XPUB_VERBOSER)
    # @!attribute read_timeout
    #   @return [Numeric, nil] read timeout in seconds (nil = no timeout)
    # @!attribute write_timeout
    #   @return [Numeric, nil] write timeout in seconds (nil = no timeout)
    # @!attribute heartbeat_interval
    #   @return [Numeric, nil] PING interval in seconds (nil = disabled)
    # @!attribute heartbeat_ttl
    #   @return [Numeric, nil] TTL advertised in PING (nil = none)
    # @!attribute heartbeat_timeout
    #   @return [Numeric, nil] time without traffic before closing (nil = use heartbeat_interval)
    # @!attribute max_message_size
    #   @return [Integer, nil] maximum message size in bytes
    # @!attribute max_message_parts
    #   @return [Integer, nil] most frames a received message may have
    #     (default 1024, like omq.rs; nil = unlimited). A peer that sends
    #     more is disconnected.
    # @!attribute max_peer_subscriptions
    #   @return [Integer, nil] most subscription prefixes (PUB/XPUB) or
    #     groups (RADIO) one peer may hold (default 65536, like omq.rs;
    #     nil = unlimited). A peer that asks for more is disconnected.
    # @!attribute sndbuf
    #   @return [Integer, nil] SO_SNDBUF size in bytes (nil = OS default)
    # @!attribute rcvbuf
    #   @return [Integer, nil] SO_RCVBUF size in bytes (nil = OS default)
    # @!attribute tcp_keepalive
    #   @return [Boolean, nil] SO_KEEPALIVE on TCP connections (nil = OS
    #     default, like libzmq's ZMQ_TCP_KEEPALIVE -1). The other
    #     +tcp_keepalive_*+ options apply only when this is true.
    # @!attribute tcp_keepalive_idle
    #   @return [Integer, nil] idle seconds before the first probe
    #     (TCP_KEEPIDLE; nil = OS default)
    # @!attribute tcp_keepalive_interval
    #   @return [Integer, nil] seconds between probes (TCP_KEEPINTVL;
    #     nil = OS default)
    # @!attribute tcp_keepalive_count
    #   @return [Integer, nil] unanswered probes before the connection
    #     drops (TCP_KEEPCNT; nil = OS default)
    # @!attribute on_mute
    #   @return [Symbol] mute strategy (:block, :drop_newest, :drop_oldest)
    # @!attribute mechanism
    #   @return [Protocol::ZMTP::Mechanism::Null, Protocol::ZMTP::Mechanism::Curve] security mechanism
    #
    attr_reader   :send_hwm,  :recv_hwm,
                  :linger,    :identity,
                  :read_timeout,          :write_timeout,
                  :heartbeat_interval,    :heartbeat_ttl,    :heartbeat_timeout,
                  :max_message_size,      :max_message_parts,
                  :max_peer_subscriptions,
                  :sndbuf,    :rcvbuf,
                  :tcp_keepalive,         :tcp_keepalive_idle,
                  :tcp_keepalive_interval, :tcp_keepalive_count,
                  :on_mute

    attr_accessor :router_mandatory,  :conflate,
                  :xpub_verbose,      :xpub_verboser,
                  :mechanism


    # @param value [Integer, nil] messages; 0 or nil = unbounded
    def send_hwm=(value)
      @send_hwm = count(:send_hwm, value, min: 0)
    end


    # @param value [Integer, nil] messages; 0 or nil = unbounded
    def recv_hwm=(value)
      @recv_hwm = count(:recv_hwm, value, min: 0)
    end


    # @param value [Numeric, nil] seconds; nil, -1 or Float::INFINITY =
    #   forever, 0 = drop on close
    def linger=(value)
      @linger = value == -1 ? Float::INFINITY : seconds(:linger, value, min: 0)
    end


    # @param value [String] up to 255 bytes; "" = none
    def identity=(value)
      raise ArgumentError, "identity must be a String, got #{value.inspect}" unless value.is_a?(String)

      if value.bytesize > MAX_IDENTITY_SIZE
        raise ArgumentError, "identity must be at most #{MAX_IDENTITY_SIZE} bytes, got #{value.bytesize}"
      end

      @identity = value
    end


    # @param value [Numeric, nil] seconds; nil or -1 = no timeout
    def read_timeout=(value)
      @read_timeout = timeout(:read_timeout, value)
    end


    # @param value [Numeric, nil] seconds; nil or -1 = no timeout
    def write_timeout=(value)
      @write_timeout = timeout(:write_timeout, value)
    end


    # @param value [Numeric, nil] seconds; nil or 0 = no heartbeat
    def heartbeat_interval=(value)
      @heartbeat_interval = value == 0 ? nil : seconds(:heartbeat_interval, value, min: 0, positive: true)
    end


    # @param value [Numeric, nil] seconds; nil or 0 = advertise none
    def heartbeat_ttl=(value)
      @heartbeat_ttl = value == 0 ? nil : seconds(:heartbeat_ttl, value, min: 0, positive: true)
    end


    # @param value [Numeric, nil] seconds; nil, 0 or -1 = heartbeat_interval
    def heartbeat_timeout=(value)
      @heartbeat_timeout = value == -1 || value == 0 ? nil : seconds(:heartbeat_timeout, value, min: 0, positive: true)
    end


    # @param value [Integer, nil] bytes; nil or -1 = unlimited
    def max_message_size=(value)
      @max_message_size = value == -1 ? nil : count(:max_message_size, value, min: 0)
    end


    # @param value [Integer, nil] frames; nil = unlimited
    def max_message_parts=(value)
      @max_message_parts = count(:max_message_parts, value, min: 1)
    end


    # @param value [Integer, nil] prefixes or groups; nil = unlimited
    def max_peer_subscriptions=(value)
      @max_peer_subscriptions = count(:max_peer_subscriptions, value, min: 1)
    end


    # @param value [Integer, nil] bytes; nil or -1 = OS default
    def sndbuf=(value)
      @sndbuf = value == -1 ? nil : count(:sndbuf, value, min: 1)
    end


    # @param value [Integer, nil] bytes; nil or -1 = OS default
    def rcvbuf=(value)
      @rcvbuf = value == -1 ? nil : count(:rcvbuf, value, min: 1)
    end


    # @param value [Boolean, Integer, nil] true or 1 = on, false or 0 =
    #   off, nil or -1 = OS default
    def tcp_keepalive=(value)
      @tcp_keepalive =
        case value
        when nil, -1
          nil
        when true, 1
          true
        when false, 0
          false
        else
          raise ArgumentError, "tcp_keepalive must be nil, true, false, -1, 0 or 1, got #{value.inspect}"
        end
    end


    # @param value [Integer, nil] seconds; nil or -1 = OS default
    def tcp_keepalive_idle=(value)
      @tcp_keepalive_idle = value == -1 ? nil : count(:tcp_keepalive_idle, value, min: 1)
    end


    # @param value [Integer, nil] seconds; nil or -1 = OS default
    def tcp_keepalive_interval=(value)
      @tcp_keepalive_interval = value == -1 ? nil : count(:tcp_keepalive_interval, value, min: 1)
    end


    # @param value [Integer, nil] probes; nil or -1 = OS default
    def tcp_keepalive_count=(value)
      @tcp_keepalive_count = value == -1 ? nil : count(:tcp_keepalive_count, value, min: 1)
    end


    # @param value [Symbol] :block, :drop_newest or :drop_oldest
    def on_mute=(value)
      unless MUTE_STRATEGIES.include?(value)
        raise ArgumentError, "on_mute must be one of #{MUTE_STRATEGIES.inspect}, got #{value.inspect}"
      end

      @on_mute = value
    end


    # @return [Numeric, Range] reconnect interval in seconds, or Range
    #   for exponential backoff (begin..max)
    #
    attr_reader :reconnect_interval


    # Sets the reconnect interval. An endless Range backs off without a
    # cap and is stored with a +Float::INFINITY+ end.
    #
    # @param value [Numeric, Range] interval in seconds, or begin..max
    # @raise [ArgumentError] unless the interval (or Range begin) is a
    #   positive finite number and the Range end is not below its begin
    #
    def reconnect_interval=(value)
      @reconnect_interval = validate_reconnect_interval(value)
    end


    # Seconds one connect or handshake attempt may take: the reconnect
    # interval, or the Range end (its begin when endless), but at least
    # 0.5.
    #
    # @return [Numeric]
    #
    def attempt_timeout
      ri = @reconnect_interval
      ri = ri.end.finite? ? ri.end : ri.begin if ri.is_a?(Range)
      [ri, 0.5].max
    end


    # @return [Boolean] true if router_mandatory is set
    alias_method :router_mandatory?, :router_mandatory

    # @return [Numeric, nil] alias for #read_timeout
    alias_method :recv_timeout,      :read_timeout

    # @param val [Numeric, nil] alias for #read_timeout=
    alias_method :recv_timeout=,     :read_timeout=

    # @return [Numeric, nil] alias for #write_timeout
    alias_method :send_timeout,      :write_timeout

    # @param val [Numeric, nil] alias for #write_timeout=
    alias_method :send_timeout=,     :write_timeout=


    private


    def validate_reconnect_interval(value)
      case value
      when Range
        min = value.begin
        max = value.end || Float::INFINITY

        unless positive_finite?(min) && max.is_a?(Numeric) && max >= min
          raise ArgumentError, "reconnect_interval Range needs a positive finite begin and an end >= begin, got #{value.inspect}"
        end

        min..max
      when Numeric
        unless positive_finite?(value)
          raise ArgumentError, "reconnect_interval must be a positive finite number, got #{value.inspect}"
        end

        value
      else
        raise ArgumentError, "reconnect_interval must be a Numeric or a Range, got #{value.inspect}"
      end
    end


    def positive_finite?(value)
      value.is_a?(Numeric) && value.positive? && value.finite?
    end


    # @return [Integer, nil] +value+ if nil or an Integer >= +min+
    def count(name, value, min:)
      return value if value.nil? || (value.is_a?(Integer) && value >= min)

      raise ArgumentError, "#{name} must be nil or an Integer >= #{min}, got #{value.inspect}"
    end


    # @return [Numeric, nil] +value+ if nil or a Numeric >= +min+ (> +min+
    #   if +positive+)
    def seconds(name, value, min:, positive: false)
      return value if value.nil?

      if value.is_a?(Numeric) && (positive ? value > min : value >= min)
        return value
      end

      raise ArgumentError, "#{name} must be nil or a number of seconds #{positive ? ">" : ">="} #{min}, got #{value.inspect}"
    end


    # @return [Numeric, nil] seconds, nil for no timeout
    def timeout(name, value)
      return nil if value == -1 || value == Float::INFINITY

      seconds(name, value, min: 0)
    end

  end
end
