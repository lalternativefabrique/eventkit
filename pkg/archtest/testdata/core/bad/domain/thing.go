package domain

import (
	"github.com/jackc/pgx/v5"

	"example.com/core/good/domain"
)

type Thing struct {
	conn pgx.Conn
	task domain.Task
}
