resource "aws_security_group" "mwaa" {
  name        = "civicflow-mwaa-sg"
  description = "Security group for CivicFlow MWAA"
  vpc_id      = aws_vpc.main.id

  tags = {
    Name = "civicflow-mwaa-sg"
  }
}

resource "aws_vpc_security_group_ingress_rule" "mwaa_internal" {
  security_group_id            = aws_security_group.mwaa.id
  referenced_security_group_id = aws_security_group.mwaa.id

  ip_protocol = "-1"

  description = "Allow internal MWAA communication"
}

resource "aws_vpc_security_group_egress_rule" "mwaa_outbound" {
  security_group_id = aws_security_group.mwaa.id

  cidr_ipv4   = "0.0.0.0/0"
  ip_protocol = "-1"

  description = "Allow outbound traffic"
}