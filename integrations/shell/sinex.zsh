# Sinex shell integration for zsh: one execution token per command.
#
# Source from an interactive zsh (the NixOS module does this). For each
# command the shell runs, preexec makes a UUIDv7 execution token, hands it to
# kitty as the `sinex_execution` user variable, and precmd reports the
# finished execution (token, command, cwd, start, duration, exit and the Atuin
# row started for it) through `sinex-session report-command`, in the
# background. Nothing here waits on Sinex.
[[ -o interactive ]] || return 0
(( ${+_sinex_loaded} )) && return 0
typeset -g _sinex_loaded=1
zmodload zsh/datetime 2>/dev/null || return 0

typeset -g _sinex_bin=${SINEX_SESSION_BIN:-sinex-session}
typeset -g SINEX_EXECUTION= SINEX_LAST_EXECUTION= _sinex_origin= _sinex_started_ns= _sinex_command= _sinex_atuin_session= _sinex_cwd=
typeset -ga _sinex_terminal=()
typeset -gi _sinex_counter=0
typeset -g _sinex_base64='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'

# A UUIDv7 in REPLY: the millisecond, then a per-shell counter, the shell's
# process ID and random bits, so tokens made on one host never repeat. It
# runs in the shell itself, so the counter advances.
_sinex_uuid7() {
  local -i ms=$(( $1 / 1000000 ))
  local -i counter=$(( _sinex_counter++ & 0xfff ))
  local -i rand=$(( ($$ & 0x3fffff) << 40 | RANDOM << 25 | RANDOM << 10 | (RANDOM & 0x3ff) ))
  printf -v REPLY '%08x-%04x-7%03x-%04x-%012x' $(( ms >> 16 )) $(( ms & 0xffff )) $counter \
    $(( 0x8000 | (rand >> 48 & 0x3fff) )) $(( rand & 0xffffffffffff ))
}

# Base64 of ASCII text, for kitty's user variables.
_sinex_b64() {
  local text=$1 out= ch
  local -i i a b c
  for (( i = 0; i < ${#text}; i += 3 )); do
    ch=${text[i+1]}; a=$(( #ch )); b=0; c=0
    if (( i + 2 <= ${#text} )); then ch=${text[i+2]}; b=$(( #ch )); fi
    if (( i + 3 <= ${#text} )); then ch=${text[i+3]}; c=$(( #ch )); fi
    out+=${_sinex_base64[$(( (a >> 2) + 1 ))]}
    out+=${_sinex_base64[$(( ((a & 3) << 4 | b >> 4) + 1 ))]}
    if (( i + 2 <= ${#text} )); then out+=${_sinex_base64[$(( ((b & 15) << 2 | c >> 6) + 1 ))]}; else out+='='; fi
    if (( i + 3 <= ${#text} )); then out+=${_sinex_base64[$(( (c & 63) + 1 ))]}; else out+='='; fi
  done
  print -rn -- $out
}

_sinex_preexec() {
  _sinex_started_ns=$(( epochtime[1] * 1000000000 + epochtime[2] ))
  _sinex_uuid7 $_sinex_started_ns
  SINEX_EXECUTION=$REPLY
  _sinex_command=$1
  _sinex_origin=${SINEX_EXECUTION_ORIGIN:-}
  if [[ $_sinex_origin != automation && -n ${SINNIX_SHELL_AI_INSERTED:-} &&
        "$1" == "$SINNIX_SHELL_AI_INSERTED" ]]; then
    _sinex_origin=assisted
  fi
  unset SINNIX_SHELL_AI_INSERTED
  _sinex_cwd=$PWD
  _sinex_atuin_session=${ATUIN_SESSION:-}
  _sinex_terminal=()
  if [[ ${SINEX_EXECUTION_CAPTURE:-} == 1 && -n ${KITTY_WINDOW_ID:-} && -n ${KITTY_PID:-} ]] &&
      printf '\e]1337;SetUserVar=sinex_execution=%s\a' "$(_sinex_b64 $SINEX_EXECUTION)" 2>/dev/null > /dev/tty; then
    _sinex_terminal=(--kitty-output-window "$KITTY_WINDOW_ID" --kitty-pid "$KITTY_PID")
  fi
}

_sinex_precmd() {
  local -i exit=$?
  [[ -n $SINEX_EXECUTION ]] || return 0
  SINEX_LAST_EXECUTION=$SINEX_EXECUTION
  SINEX_EXECUTION=
  [[ ${SINEX_EXECUTION_CAPTURE:-} == 1 ]] || return 0
  local -i ended=$(( epochtime[1] * 1000000000 + epochtime[2] ))
  if (( ${#_sinex_terminal} )); then
    printf '\e]1337;SetUserVar=sinex_execution_end=%s\a' "$(_sinex_b64 $SINEX_LAST_EXECUTION)" 2>/dev/null > /dev/tty
  fi
  local -a origin=()
  case $_sinex_origin in
    automation|assisted) origin=(--origin "$_sinex_origin");;
  esac
  SINEX_EXECUTION_CAPTURE=1 "$_sinex_bin" report-command --shell zsh --execution "$SINEX_LAST_EXECUTION" \
    --started-at-ns "$_sinex_started_ns" --ended-at-ns "$ended" --exit "$exit" \
    --cwd "$_sinex_cwd" --session "$$" --atuin-id "${ATUIN_HISTORY_ID:-}" --atuin-session "$_sinex_atuin_session" \
    "${_sinex_terminal[@]}" "${origin[@]}" -- "$_sinex_command" &>/dev/null &!
}

# Ours runs first in preexec, so kitty has the token before its own hook
# marks the command's start, and first in precmd, so Atuin's row ID (set by
# Atuin's preexec, cleared by its precmd) is still there to record.
_sinex_order() {
  preexec_functions=(_sinex_preexec ${preexec_functions:#_sinex_preexec})
  precmd_functions=(_sinex_precmd ${precmd_functions:#_sinex_precmd})
}
_sinex_first_prompt() {
  _sinex_order
  precmd_functions=(${precmd_functions:#_sinex_first_prompt})
}
typeset -ga preexec_functions precmd_functions
preexec_functions=(_sinex_preexec $preexec_functions)
precmd_functions=(_sinex_precmd $precmd_functions _sinex_first_prompt)
