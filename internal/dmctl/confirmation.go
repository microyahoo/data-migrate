package dmctl

import (
	"context"
	"os"
)

type confirmedTarget struct {
	app      *application
	selected *authorization
}

func (target confirmedTarget) check(ctx context.Context) error {
	current, err := target.app.store.access(ctx, nil)
	if err != nil {
		return err
	}
	before := target.selected.config
	if !sameConfig(current, before) {
		return failure(6, "config_changed")
	}
	if target.app.token != target.selected.explicitToken || target.selected.passwordAuth && (os.Getenv("DMCTL_USERNAME") != target.selected.username || os.Getenv("DMCTL_PASSWORD") != target.selected.password) {
		return failure(6, "credentials_changed")
	}
	return nil
}

func sameSession(left, right *session) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.Environment == right.Environment && left.Token == right.Token && left.Username == right.Username && left.Owner == right.Owner && left.Expires.Equal(right.Expires)
}

func (target confirmedTarget) authorized(ctx context.Context, action func(api, string) error) error {
	if err := target.check(ctx); err != nil {
		return err
	}
	if target.selected.anonymous {
		return target.selected.authorized(ctx, false, action)
	}
	confirmedOwner := ""
	if target.selected.explicitToken == "" && !target.selected.passwordAuth {
		confirmedOwner = target.selected.config.Session.Owner
		if target.selected.username != "" && target.selected.password != "" {
			if err := target.selected.authorized(ctx, true, func(client api, token string) error {
				_, err := client.me(ctx, token)
				return err
			}); err != nil {
				return err
			}
		}
	}
	return target.selected.authorized(ctx, false, func(client api, token string) error {
		if err := target.check(ctx); err != nil {
			return err
		}
		if confirmedOwner != "" && target.selected.config.Session.Owner != confirmedOwner {
			return failure(6, "credentials_changed")
		}
		return action(client, token)
	})
}
