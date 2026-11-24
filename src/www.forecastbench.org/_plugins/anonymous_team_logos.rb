# frozen_string_literal: true

require "json"

# The logo of each anonymous team the leaderboard documents name, made at build time. The job names
# an anonymous team's logo file `anonymous_<n>.svg` in the rows' logo columns; the site makes that
# file, so a document's rows are all a logo needs.
module AnonymousTeamLogos
  # `{num}` is the team's number, in its two places.
  TEMPLATE = <<~'SVG'
    <svg
      height="1em"
      width="1em"
      style="flex:none;line-height:1"
      viewBox="16 8 36 44"
      xmlns="http://www.w3.org/2000/svg"
    >
      <title>Anonymous Ghost {num}</title>

      <!-- Arcade-style blue ghost -->
      <path
        d="
          M20 48
          V26
          C20 17 25.5 12 32 12
          C38.5 12 44 17 44 26
          V48
          L40 46
          L36 48
          L32 46
          L28 48
          L24 46
          L20 48
          Z
        "
        fill="#1E3A8A"
      />

      <!-- Big white eyes -->
      <circle cx="28" cy="26" r="2.4" fill="#FFFFFF" />
      <circle cx="36" cy="26" r="2.4" fill="#FFFFFF" />

      <!-- Number badge (change this character for 1, 2, 3, ...) -->
      <text
        x="59" y="50"
        text-anchor="end"
        dominant-baseline="alphabetic"
        font-family="system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif"
        font-size="24"
        fill="#000000"
      >
        {num}
      </text>
    </svg>
  SVG

  # The file name of an anonymous team's logo, as the job writes it into a row.
  FILE_NAME = /\Aanonymous_(\d+)\.svg\z/

  DOCUMENTS = "assets/data"
  LOGOS = "assets/images/org_logos"

  # A logo with no source file: it writes its content where a static file would be copied.
  class Logo < Jekyll::StaticFile
    def initialize(site, name, content)
      super(site, site.source, LOGOS, name)
      @content = content
    end

    # No file to stat: the build's time stands in.
    def modified_time
      @site.time
    end

    def write(dest)
      dest_path = destination(dest)
      FileUtils.mkdir_p(File.dirname(dest_path))
      File.binwrite(dest_path, @content)
      true
    end
  end

  # Adds a logo for each anonymous team's logo file a `logo` column of a document names.
  class Generator < Jekyll::Generator
    safe true

    def generate(site)
      dir = File.join(site.source, DOCUMENTS)
      names = Dir.glob("leaderboard_*.json", base: dir).sort.flat_map do |path|
        # Read as Jekyll reads every file, in the site's encoding, not the locale's.
        document = JSON.parse(File.read(File.join(dir, path), **site.file_read_opts))
        document["columns"].select { |column| column["format"] == "logo" }.flat_map do |column|
          # A logo column's fields are the name shown and the logo's file name.
          file = column["fields"][1]
          document["rows"].map { |row| row[file] }
        end
      end
      names.grep(FILE_NAME).uniq.each do |name|
        number = name[FILE_NAME, 1]
        site.static_files << Logo.new(site, name, TEMPLATE.gsub("{num}", number))
      end
    end
  end
end
