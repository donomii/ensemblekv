#!/usr/bin/env xsh
cd $XSH_SCRIPT_DIR
go build ./...
exit [last-exit-code]
