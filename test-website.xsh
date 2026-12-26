#!/usr/bin/env xsh
cd $XSH_SCRIPT_DIR

func must_ok {msg |
	if [eq [last-exit-code] 0] {
		id 0
	} else {
		puts [join [list "test-website failed: " msg] ""]
		exit 1
	}
}

with {base tmp1 tmp2} = {
	[join [list "file://" $XSH_SCRIPT_DIR "/website"] ""]
	[trimRight [lindex [mktemp -d] 1]]
	[trimRight [lindex [mktemp -d] 1]]
} {
	# 1. Test prebuilt macOS Universal 2 installer + real ensemble+extent round-trip and revision recovery
	env [join [list "HOME=" tmp1] ""] [join [list "ENSEMBLEKV_INSTALL_BASE=" base] ""] /bin/sh website/install.sh
	must_ok "install prebuilt macOS Universal 2 archive"

	with {tool_bin store_dir out_dir v1_txt v2_txt} = {
		[join [list tmp1 "/.local/bin/ensemblekv-tool"] ""]
		[join [list tmp1 "/store"] ""]
		[join [list tmp1 "/recovered"] ""]
		[join [list tmp1 "/recovered/6275696c643a3432value1.txt"] ""]
		[join [list tmp1 "/recovered/6275696c643a3432value2.txt"] ""]
	} {
		tool_bin -dir store_dir -type ensemble -base extent -key "build:42" -value "queued"
		must_ok "write first revision with ensemblekv-tool"
		tool_bin -dir store_dir -type ensemble -base extent -key "build:42" -value "passed (177s)"
		must_ok "write second revision with ensemblekv-tool"
		tool_bin -dir store_dir -type ensemble -base extent -keyhex "6275696c643a3432" -output out_dir
		must_ok "recover historical revisions with ensemblekv-tool"

		if [and [eq [lindex [cat v1_txt] 1] "queued"] [eq [lindex [cat v2_txt] 1] "passed (177s)"]] {
			id 0
		} else {
			puts "unexpected recovered revision contents"
			rm -rf tmp1 tmp2
			exit 1
		}
	}

	# 2. Test source archive fallback installation path
	with {modcache} = { [trimRight [lindex [go env GOMODCACHE] 1]] } {
		env [join [list "HOME=" tmp2] ""] [join [list "GOMODCACHE=" modcache] ""] [join [list "ENSEMBLEKV_INSTALL_BASE=" base] ""] "ENSEMBLEKV_FROM_SOURCE=1" /bin/sh website/install.sh
		must_ok "install from source archive"
	}

	chmod -R u+w tmp1 tmp2
	rm -rf tmp1 tmp2
	puts "Verified website/install.sh (prebuilt Universal 2 + source build) and ensemblekv-tool revision recovery."
}
