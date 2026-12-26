#!/usr/bin/env xsh
cd $XSH_SCRIPT_DIR

func must_ok {msg |
	if [eq [last-exit-code] 0] {
		id 0
	} else {
		puts [join [list "release-website failed: " msg] ""]
		exit 1
	}
}

with {ver tmpdir webdir} = { "v0.2.0" [trimRight [lindex [mktemp -d] 1]] [join [list $XSH_SCRIPT_DIR "/website"] ""] } {
	with {
		srcdir
		macdir
		lindir
		linarmdir
		mac_tar
		lin_tar
		linarm_tar
		src_tar
	} = {
		[join [list tmpdir "/src"] ""]
		[join [list tmpdir "/ensemblekv-" ver "-macos"] ""]
		[join [list tmpdir "/ensemblekv-" ver "-linux-amd64"] ""]
		[join [list tmpdir "/ensemblekv-" ver "-linux-arm64"] ""]
		[join [list webdir "/ensemblekv-" ver "-macos-universal2.tar.gz"] ""]
		[join [list webdir "/ensemblekv-" ver "-linux-amd64.tar.gz"] ""]
		[join [list webdir "/ensemblekv-" ver "-linux-arm64.tar.gz"] ""]
		[join [list webdir "/ensemblekv-" ver "-source.tar.gz"] ""]
	} {
		mkdir -p srcdir webdir macdir lindir linarmdir
		must_ok "create staging directories"

		git archive --format=tar.gz [join [list "--prefix=ensemblekv-" ver "/"] ""] -o src_tar HEAD
		must_ok "export committed HEAD source archive"

		tar -xzf src_tar --strip-components=1 -C srcdir
		must_ok "extract clean HEAD source"

		# macOS Universal 2 (arm64 + amd64): ensemblekv-tool
		with {arm_out amd_out uni_out} = {
			[join [list tmpdir "/ensemblekv-tool-arm64"] ""]
			[join [list tmpdir "/ensemblekv-tool-amd64"] ""]
			[join [list macdir "/ensemblekv-tool"] ""]
		} {
			env "CGO_ENABLED=0" "GOOS=darwin" "GOARCH=arm64" go -C srcdir build -trimpath "-ldflags=-s -w" -o arm_out ./tool
			must_ok "build darwin/arm64 ensemblekv-tool"
			env "CGO_ENABLED=0" "GOOS=darwin" "GOARCH=amd64" go -C srcdir build -trimpath "-ldflags=-s -w" -o amd_out ./tool
			must_ok "build darwin/amd64 ensemblekv-tool"
			lipo -create -output uni_out arm_out amd_out
			must_ok "lipo Universal 2 ensemblekv-tool"
			codesign --force --sign - uni_out
			must_ok "ad-hoc sign ensemblekv-tool"
			codesign --verify --strict uni_out
			must_ok "verify signature on ensemblekv-tool"
		}
		mv macdir [join [list tmpdir "/ensemblekv-" ver] ""]
		tar -czf mac_tar -C tmpdir [join [list "ensemblekv-" ver] ""]
		must_ok "archive macOS Universal 2 release"
		rm -rf [join [list tmpdir "/ensemblekv-" ver] ""]

		# Linux amd64: ensemblekv-tool
		env "CGO_ENABLED=0" "GOOS=linux" "GOARCH=amd64" go -C srcdir build -trimpath "-ldflags=-s -w" -o [join [list lindir "/ensemblekv-tool"] ""] ./tool
		must_ok "build linux/amd64 ensemblekv-tool"
		mv lindir [join [list tmpdir "/ensemblekv-" ver] ""]
		tar -czf lin_tar -C tmpdir [join [list "ensemblekv-" ver] ""]
		must_ok "archive Linux amd64 release"
		rm -rf [join [list tmpdir "/ensemblekv-" ver] ""]

		# Linux arm64: ensemblekv-tool
		env "CGO_ENABLED=0" "GOOS=linux" "GOARCH=arm64" go -C srcdir build -trimpath "-ldflags=-s -w" -o [join [list linarmdir "/ensemblekv-tool"] ""] ./tool
		must_ok "build linux/arm64 ensemblekv-tool"
		mv linarmdir [join [list tmpdir "/ensemblekv-" ver] ""]
		tar -czf linarm_tar -C tmpdir [join [list "ensemblekv-" ver] ""]
		must_ok "archive Linux arm64 release"
		rm -rf [join [list tmpdir "/ensemblekv-" ver] ""]

		puts [trimRight [lindex [shasum -a 256 mac_tar lin_tar linarm_tar src_tar] 1]]
		puts [trimRight [lindex [ls -lh mac_tar lin_tar linarm_tar src_tar] 1]]
		rm -rf tmpdir
	}
}
