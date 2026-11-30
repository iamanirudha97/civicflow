provider "aws" {
  region  = "us-east-1"
  profile = "civicflow"

  default_tags {
    tags = {
      Project   = "CivicFlow"
      ManagedBy = "Terraform"
    }
  }
}