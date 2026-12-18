package bad

import (
	"github.com/labstack/echo/v4"

	"example.com/core/bad/application/do_it"
)

type Service struct{ h *do_it.Handler }

func (s *Service) Do(c echo.Context) error { return s.h.Handle(c.Request().Context(), nil) }
