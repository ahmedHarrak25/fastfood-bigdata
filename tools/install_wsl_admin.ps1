# Installation de WSL et activation des features Windows requises par Docker.
# A exécuter DANS UNE SESSION ADMINISTRATEUR (élèvation via Start-Process -Verb RunAs).
# Toutes les sorties sont journalisées dans %TEMP%\wsl_install_log.txt
$ErrorActionPreference = "Continue"
# Chemin FIXE (pas $env:TEMP) : le compte élevé peut différer de scame.
$log = "C:\ProgramData\fastfood_wsl_install.log"
"=== Installation WSL — $(Get-Date) ===" | Out-File $log -Encoding utf8

# 1. Features Windows optionnelles (souvent : reboot requis après coup)
dism /online /enable-feature /featurename:Microsoft-Windows-Subsystem-Linux /all /norestart 2>&1 | Out-File $log -Append -Encoding utf8
dism /online /enable-feature /featurename:VirtualMachinePlatform /all /norestart 2>&1 | Out-File $log -Append -Encoding utf8

# 2. Package WSL moderne (binaire wsl.exe complet, en remplacement du stub Store)
winget install --id Microsoft.WSL -e --silent --accept-package-agreements --accept-source-agreements 2>&1 | Out-File $log -Append -Encoding utf8

"=== FIN ===" | Out-File $log -Append -Encoding utf8
