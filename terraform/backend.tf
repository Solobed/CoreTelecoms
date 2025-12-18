terraform {
  backend "s3" {
    bucket       = "coretelecoms-state-file"
    key          = "production/production.tfstate"
    region       = "eu-north-1"
    encrypt      = true
    use_lockfile = true
  }
}
