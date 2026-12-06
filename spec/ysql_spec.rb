# -*- rspec -*-
# encoding: utf-8

require_relative 'helpers'

require 'ysql'

describe YSQL do

	it "knows what version of the libpq library is loaded" do
		expect( YSQL.library_version ).to be_an(Integer )
		expect( YSQL.library_version ).to be >= 90100
	end

	it "can format the pg version" do
		expect( YSQL.version_string ).to be_an(String )
		expect( YSQL.version_string ).to match(/PG \d+\.\d+\.\d+/)
		expect( YSQL.version_string(true) ).to be_an(String )
		expect( YSQL.version_string(true) ).to match(/PG \d+\.\d+\.\d+/)
	end

	it "can select which of both security libraries to initialize" do
		# This setting does nothing here, because there is already a connection
		# to the server, at this point in time.
		YSQL.init_openssl(false, true)
		YSQL.init_openssl(1, 0)
	end

	it "can select whether security libraries to initialize" do
		# This setting does nothing here, because there is already a connection
		# to the server, at this point in time.
		YSQL.init_ssl(false)
		YSQL.init_ssl(1)
	end


	it "knows whether or not the library is threadsafe" do
		expect( YSQL ).to be_threadsafe()
	end

	it "tells about the libpq library path" do
		expect( YSQL::POSTGRESQL_LIB_PATH ).to include("/")
	end

	it "can #connect" do
		c = YSQL.connect(@conninfo)
		expect( c ).to be_a_kind_of(YSQL::Connection )
		c.close
	end

	it "can #connect with block" do
		bres = YSQL.connect(@conninfo) do |c|
			res = c.exec "SELECT 5"
			expect( res.values ).to eq( [["5"]] )
			55
		end

		expect( bres ).to eq( 55 )
	end

	it "should provide constants in a Ractor", :ractor do
		vals = Ractor.new(@conninfo) do |conninfo|
			[YSQL.library_version, YSQL.version_string, YSQL.threadsafe?, YSQL::VERSION, YSQL::POSTGRESQL_LIB_PATH]
		end.value

		expect( vals ).to eq(
			[YSQL.library_version, YSQL.version_string, YSQL.threadsafe?, YSQL::VERSION, YSQL::POSTGRESQL_LIB_PATH]
		)
	end

	it "native gem's C-ext file shouldn't contain any rpath or other build-related paths" do
		skip "applies to native binary gems only" unless YSQL::IS_BINARY_GEM
		cext_fname = $LOADED_FEATURES.grep(/ysql_ext/).first
		expect(cext_fname).not_to be_nil
		cext_text = File.binread(cext_fname)
		expect(cext_text).to match(/Init_ysql_ext/) # C-ext should contain the init function
		expect(cext_text).not_to match(/usr\/local/) # there should be no rpath to /usr/local/rake-compiler/ruby/x86_64-unknown-linux-musl/ruby-3.4.5/lib or so
		expect(cext_text).not_to match(/home\//) # there should be no path to /home/ or so
	end

	it "C-ext sources don't call ctype.h functions, which are undefined for bytes >= 0x80 in a plain char" do
		calls = Dir[File.expand_path("../ext/*.[ch]", __dir__)].flat_map do |fname|
			File.binread(fname).lines.each_with_index.filter_map do |line, index|
				next if line =~ %r{\A\s*(/?\*|//)}
				"#{File.basename(fname)}:#{index + 1}" if line =~ /(?<!\w)(is(alnum|alpha|blank|cntrl|digit|graph|lower|print|punct|space|upper|xdigit)|to(lower|upper))\s*\(/
			end
		end
		expect(calls).to be_empty, "use the rb_is*() functions of ruby.h instead: #{calls.join(", ")}"
	end

	it "native gem's libpq file shouldn't contain any rpath or other build-related paths" do
		skip "applies to native binary gems only" unless YSQL::IS_BINARY_GEM

		libpq_fname = case RUBY_PLATFORM
			when /mingw|mswin/ then "libpq.dll"
			when /linux/ then "libpq-ruby-pg.so.1"
			when /darwin/ then "libpq-ruby-pg.1.dylib"
		end

		path = File.join(YSQL::POSTGRESQL_LIB_PATH, libpq_fname)
		text = File.binread(path)
		expect(text).to match(/PQconnectdb/) # libpq should contain the connect function
		expect(text).not_to match(/usr\/local/) # there should be no rpath to build dirs
		expect(text).not_to match(/home\//) # there should be no path to /home/.../ports/ or so
	end
end
