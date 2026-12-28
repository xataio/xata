package cells_test

import (
	"context"
	"errors"
	"testing"

	clustersv1 "xata/gen/proto/clusters/v1"
	"xata/services/projects/cells"
	"xata/services/projects/cells/cellsmock"
	"xata/services/projects/store"
	"xata/services/projects/store/mocks"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestCreateBranch(t *testing.T) {
	branch := &store.Branch{ID: "branch-1", CellID: "cell-1"}
	config := &store.CreateBranchConfiguration{Name: "dev"}
	createErr := errors.New("create failed")

	tests := map[string]struct {
		provisioned bool
		createErr   error
		lookupErr   error
		wantDelete  bool
	}{
		"branch is created": {
			provisioned: true,
		},
		"create fails before provisioning": {
			createErr: createErr,
		},
		"create is rolled back": {
			provisioned: true,
			createErr:   createErr,
			lookupErr:   store.ErrBranchNotFound{ID: branch.ID},
			wantDelete:  true,
		},
		"create returns an error but the branch was committed": {
			provisioned: true,
			createErr:   createErr,
		},
		"branch lookup fails": {
			provisioned: true,
			createErr:   createErr,
			lookupErr:   errors.New("lookup failed"),
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			notCancelled := mock.MatchedBy(func(ctx context.Context) bool { return ctx.Err() == nil })

			mockStore := mocks.NewProjectsStore(t)
			mockCells := cellsmock.NewCells(t)
			mockClient := cellsmock.NewCellClient(t)

			mockStore.EXPECT().CreateBranch(mock.Anything, "org-1", "project-1", "cell-1", config, mock.Anything).
				RunAndReturn(func(_ context.Context, _, _, _ string, _ *store.CreateBranchConfiguration, provisionFn func(*store.Branch, *store.Project) error) (*store.Branch, error) {
					if tt.provisioned {
						require.NoError(t, provisionFn(branch, &store.Project{}))
					}
					cancel()
					if tt.createErr != nil {
						return nil, tt.createErr
					}
					return branch, nil
				}).Once()
			if tt.provisioned && tt.createErr != nil {
				mockStore.EXPECT().DescribeBranch(notCancelled, "org-1", "project-1", branch.ID).Return(nil, tt.lookupErr).Once()
			}
			if tt.wantDelete {
				mockCells.EXPECT().GetCellConnection(notCancelled, "org-1", "cell-1").Return(mockClient, nil).Once()
				mockClient.EXPECT().DeletePostgresCluster(notCancelled, &clustersv1.DeletePostgresClusterRequest{Id: branch.ID}).Return(nil, nil).Once()
				mockClient.EXPECT().DeleteBranchIPFiltering(notCancelled, &clustersv1.DeleteBranchIPFilteringRequest{BranchId: branch.ID}).Return(nil, nil).Once()
				mockClient.EXPECT().Close().Return(nil).Once()
			}

			got, err := cells.CreateBranch(ctx, mockStore, mockCells, "org-1", "project-1", "cell-1", config, func(*store.Branch, *store.Project) error {
				return nil
			})

			if tt.createErr != nil {
				require.Equal(t, tt.createErr, err)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, branch, got)
		})
	}
}
