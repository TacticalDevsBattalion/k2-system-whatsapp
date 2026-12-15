// Єдиний CI К-2 (Jenkins, збірки в k3s) — спільний пайплайн TacticalDevsBattalion/k2-jenkins-lib (vars/k2App.groovy).
// PR: Semgrep → образ → Trivy → перевірка шаблону деплою. main: + push у Nexus, SBOM, деплой.
// Semgrep поки лише звітує (semgrepBlock: false) — після розбору знахідок увімкнути блокування; тести — наступним кроком.
@Library('k2@feat/deploy-kustomize') _  // ТИМЧАСОВО: k2-jenkins-lib#6 — повернути 'k2' перед мерджем
k2App(
  image: 'whatsapp/reader',
  namespace: 'whatsapp',
  service: 'wa-reader',
  versionFile: 'VERSION',
  semgrep: 'p/default p/secrets p/dockerfile p/golang',
  semgrepBlock: false,
  rollout: [],   // друга репліка — резерв сесії WhatsApp (readiness 503 за задумом), rollout status не завершиться
  deployVars: [HOST: 'whatsapp.kub.k2.lan', BASE_PATH: '/whatsapp'],
)
