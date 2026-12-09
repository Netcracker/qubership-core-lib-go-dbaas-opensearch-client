package osdbaas

import (
	"context"
	"strings"

	"github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3/cache"
	"github.com/opensearch-project/opensearch-go/v5/opensearchapi"
)

type OpensearchClient interface {
	GetClient(ctx context.Context) (*opensearchapi.Client, error)
	GetPrefix(ctx context.Context) (string, error)
	Normalize(ctx context.Context, name string) (string, error)
}

type OpensearchClientImpl struct {
	osClientImpl *osClientImpl
}

func (this *OpensearchClientImpl) GetClient(ctx context.Context) (*opensearchapi.Client, error) {
	clientImpl := this.osClientImpl
	classifier := this.osClientImpl.params.Classifier(ctx)
	params := this.osClientImpl.params.BaseDbParams
	key := cache.NewKey(DB_TYPE, classifier)
	conn, err := clientImpl.opensearchCache.Cache(key, clientImpl.createNewOsClient(ctx, classifier))
	if err != nil {
		logger.ErrorC(ctx, "Can't get transport client")
		return nil, err
	}
	osClient := conn.(*osCache)
	checked := osClient.client
	if valid, err := clientImpl.isPasswordValid(ctx, osClient); !valid && err == nil {
		unlock := clientImpl.lockPasswordRefresh(key)
		defer unlock()
		// Another refresh may have replaced the client while the password check ran.
		if osClient.client != checked {
			return osClient.client, nil
		}
		logger.Info("authentication error, try to get new password")
		password, err := clientImpl.getNewPassword(ctx, classifier, params)
		if err != nil {
			return nil, err
		}
		clientImpl.osConfig.Password = password
		previous := osClient.client
		osClient.client, err = clientImpl.newAPIClient()
		if err != nil {
			osClient.client = previous
			return nil, err
		}
		closePreviousOpensearchClient(previous)
		logger.Info("db password updated successfully")
	} else if err != nil {
		return nil, err
	}

	return osClient.client, nil
}

func (this *OpensearchClientImpl) GetPrefix(ctx context.Context) (string, error) {
	clientImpl := this.osClientImpl
	classifier := clientImpl.params.Classifier(ctx)
	key := cache.NewKey(DB_TYPE, classifier)
	conn, err := clientImpl.opensearchCache.Cache(key, clientImpl.createNewOsClient(ctx, classifier))
	if err != nil {
		logger.ErrorC(ctx, "Can't get resource prefix")
		return "", err
	}
	osClient := conn.(*osCache)
	return osClient.connectionProperties["resourcePrefix"].(string), nil
}

func (this *OpensearchClientImpl) Normalize(ctx context.Context, name string) (string, error) {
	prefix, err := this.GetPrefix(ctx)
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(name, prefix+*this.osClientImpl.params.Delimiter) {
		return name, nil
	}
	return prefix + *this.osClientImpl.params.Delimiter + name, nil
}
