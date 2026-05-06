# shellrec.zsh — zsh side of the recorder.
# Source this from ~/.zshrc, AFTER the wezterm shell-integration script
# (so OSC 133 prompt zones are already being emitted).
#
# Design:
#   - One persistent fd (9) per shell, opened once at .zshrc time via
#     zsh/net/socket. Sending an event = one write() syscall. ~microseconds.
#   - preexec sends a `begin` event with the typed command line.
#   - precmd sends an `end` event with $? (the prior command's exit code).
#   - The Rust daemon does the heavy lifting (`wezterm cli get-text`, JSONL
#     append) AFTER your prompt has already redrawn — interactive cost ~ 0.
#
# Skips:
#   - root shells entirely (EUID == 0)
#   - command lines starting with sudo / doas / su
#
# If anything fails (daemon not running, socket gone, etc.) the hooks
# silently disable themselves for this shell. They don't break your prompt.

# Don't record root.
[[ $EUID -eq 0 ]] && return 0

zmodload zsh/datetime  2>/dev/null || return 0   # gives us $EPOCHREALTIME
zmodload zsh/net/socket 2>/dev/null || return 0  # gives us `zsocket`

: ${SHELLREC_SOCKET:="${XDG_RUNTIME_DIR:-/tmp}/shellrec.sock"}

# Stable session id: unix-epoch microseconds + pid. Won't collide.
SHELLREC_SESSION="${EPOCHREALTIME//./}-$$"
typeset -g SHELLREC_FD=""

_shellrec_connect() {
    [[ -S $SHELLREC_SOCKET ]] || return 1
    # zsocket -d N opens an AF_UNIX SOCK_STREAM on fd N.
    if zsocket -d 9 "$SHELLREC_SOCKET" 2>/dev/null; then
        SHELLREC_FD=9
        return 0
    fi
    return 1
}
_shellrec_connect || return 0

# Cheap JSON string escape — we control the inputs (cmd, cwd) so we only
# have to handle the chars that can actually appear and break parsing.
_shellrec_jq() {
    local s=$1
    s=${s//\\/\\\\}
    s=${s//\"/\\\"}
    s=${s//$'\n'/\\n}
    s=${s//$'\r'/\\r}
    s=${s//$'\t'/\\t}
    # control chars 0x00..0x1f other than \n\r\t are vanishingly rare in
    # zsh command lines / paths; if they ever appear they'll just produce
    # a slightly ugly but still valid record on the daemon side.
    print -r -- "$s"
}

_shellrec_send() {
    [[ -n $SHELLREC_FD ]] || return 0
    if ! print -u $SHELLREC_FD -r -- "$1" 2>/dev/null; then
        # Pipe broke (daemon restarted?). Try one reconnect, then give up
        # for the lifetime of this shell.
        exec {SHELLREC_FD}>&-
        SHELLREC_FD=""
        _shellrec_connect && print -u $SHELLREC_FD -r -- "$1" 2>/dev/null || SHELLREC_FD=""
    fi
}

_shellrec_preexec() {
    [[ -n $SHELLREC_FD ]] || return
    local cmd=$1
    # Strip leading whitespace before pattern-matching the command name.
    local trimmed=${cmd##[[:space:]]##}
    case $trimmed in
        sudo|sudo\ *|doas|doas\ *|su|su\ *) return ;;
    esac

    local cmd_esc cwd_esc socket_esc
    cmd_esc=$(_shellrec_jq "$cmd")
    cwd_esc=$(_shellrec_jq "$PWD")
    socket_esc=$(_shellrec_jq "${WEZTERM_UNIX_SOCKET-}")
    local pane_field='null'
    local socket_field='null'
    [[ -n ${WEZTERM_PANE-} ]] && pane_field="\"$WEZTERM_PANE\""
    [[ -n ${WEZTERM_UNIX_SOCKET-} ]] && socket_field="\"$socket_esc\""

    _shellrec_send "{\"kind\":\"begin\",\"session\":\"$SHELLREC_SESSION\",\"cmd\":\"$cmd_esc\",\"cwd\":\"$cwd_esc\",\"pane\":$pane_field,\"wezterm_unix_socket\":$socket_field,\"ts\":$EPOCHREALTIME}"
    SHELLREC_LIVE=1
}

_shellrec_precmd() {
    local exit_code=$?   # MUST be the very first statement in precmd
    [[ -n $SHELLREC_FD && -n ${SHELLREC_LIVE-} ]] || return
    unset SHELLREC_LIVE
    _shellrec_send "{\"kind\":\"end\",\"session\":\"$SHELLREC_SESSION\",\"exit\":$exit_code,\"ts\":$EPOCHREALTIME}"
}

autoload -Uz add-zsh-hook
add-zsh-hook preexec _shellrec_preexec
add-zsh-hook precmd  _shellrec_precmd
