# Build shell for the lesphotos branch: nix-shell lesphotos-shell.nix
{ pkgs ? import (builtins.getFlake "nixpkgs") {
    system = builtins.currentSystem;
    config = { allowUnfree = true; android_sdk.accept_license = true; };
  } }:
let
  sdk = (pkgs.androidenv.composeAndroidPackages {
    platformVersions = [ "37.0" ];
    buildToolsVersions = [ "36.0.0" ];
    includeNDK = true;
    ndkVersions = [ "29.0.14206865" ];
    cmakeVersions = [ "3.31.6" ];
    includeEmulator = false;
  }).androidsdk;
in pkgs.mkShell {
  packages = [ pkgs.jdk21 ];
  ANDROID_HOME = "${sdk}/libexec/android-sdk";
  ANDROID_SDK_ROOT = "${sdk}/libexec/android-sdk";
  JAVA_HOME = pkgs.jdk21.home;
}
