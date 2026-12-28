# One NAT gateway gives the private subnets (where MWAA runs) outbound
# internet access: the SODA API and pip. One gateway in one AZ, not one per
# AZ, keeps the hourly cost down; acceptable for an assignment.

resource "aws_eip" "nat" {
  domain = "vpc"

  tags = {
    Name = "civicflow-nat-eip"
  }
}

resource "aws_nat_gateway" "main" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id

  tags = {
    Name = "civicflow-nat"
  }

  depends_on = [aws_internet_gateway.main]
}

resource "aws_route" "private_internet" {
  count = length(aws_route_table.private)

  route_table_id         = aws_route_table.private[count.index].id
  destination_cidr_block = "0.0.0.0/0"
  nat_gateway_id         = aws_nat_gateway.main.id
}
