package handrolled

import (
	"github.com/labstack/echo/v4"

	"github.com/lalternativefabrique/eventkit/pkg/cqrs"

	"example.com/core/handrolled/application/create_task"
)

func (s *Service) Create(c echo.Context) error {
	_, err := cqrs.Execute[create_task.Command, create_task.Result](c.Request().Context(), s.commands, create_task.Command{})
	return err
}
