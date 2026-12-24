#!/usr/bin/env xsh
cd $XSH_SCRIPT_DIR
go test -count=1 ./...
exit [last-exit-code]
