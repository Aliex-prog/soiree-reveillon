#!/bin/sh
# Construit « Soirée du réveillon.exe » (Windows) avec la page index.html à jour.
set -e
cd "$(dirname "$0")"
rm -rf web && mkdir web
cp -r ../index.html ../remplacee.html ../lib ../buzzer.webmanifest ../icon-192.png ../icon-512.png ../nosleep.mp4 web/
GOOS=windows GOARCH=amd64 go build -ldflags "-s -w" -o "Soirée du réveillon.exe" .
# Édition de Noël (blind test seul, décor de Noël, ports 8051+)
GOOS=windows GOARCH=amd64 go build -ldflags "-s -w -X main.edition=noel" -o "Blind test de Noël.exe" .
